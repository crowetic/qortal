// Offline feasibility probe. No Qortal API, live daemon, wallet files or external addresses.
// XMR_MONEROD_PATH=/verified/monerod node tools/xmr-trading/verify-refund-position.mjs /path/to/Qortal-Hub
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import fs from 'node:fs';
import { createRequire } from 'node:module';
import os from 'node:os';
import path from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

const binary = process.env.XMR_MONEROD_PATH;
const hub = path.resolve(process.argv[2] || '../Qortal-Hub');
const script = fileURLToPath(import.meta.url);
assert(binary && path.isAbsolute(binary), 'Set XMR_MONEROD_PATH to Linux x64 monerod 0.18.5.5');
if (process.argv[3] !== '--isolated') {
  const temp = fs.mkdtempSync(path.join(os.tmpdir(), 'qortal-refund-position-'));
  let run;
  try {
    run = spawnSync('unshare', ['--user', '--map-root-user', '--net', '--pid', '--fork', '--kill-child',
      'sh', '-ec', 'ip link set lo up; exec "$@"', 'sh', process.execPath, script, hub, '--isolated'],
      { cwd: temp, env: { PATH: process.env.PATH, HOME: temp, XMR_MONEROD_PATH: binary },
        stdio: 'inherit', timeout: 240000, killSignal: 'SIGKILL' });
  } finally {
    fs.rmSync(temp, { recursive: true, force: true, maxRetries: 3 });
  }
  if (run.error) throw run.error;
  process.exit(run.status ?? 1);
}
assert.equal(process.pid, 1);
assert.equal(process.cwd(), os.homedir());
assert(path.basename(process.cwd()).startsWith('qortal-refund-position-'));
assert.deepEqual(fs.readdirSync('.'), []);
assert.deepEqual(Object.keys(os.networkInterfaces()), ['lo']);
assert.equal(createHash('sha256').update(fs.readFileSync(binary)).digest('hex'),
  'f3feea0d0263977d13e7239f9b016ce4e99ffd3e46443c0c64693966cef0fddc');
const require = createRequire(path.join(hub, 'electron/package.json'));
assert.equal(require('./node_modules/monero-ts/package.json').version, '0.11.22');
const monero = require('monero-ts');
const endpoint = 'http://127.0.0.1:18481';
const amount = 100000000001n;
const options = { networkType: monero.MoneroNetworkType.MAINNET, regtest: true,
  proxyToWorker: false };

async function call(route, data) {
  const response = await fetch(endpoint + '/' + route, {
    method: 'POST', redirect: 'error', signal: AbortSignal.timeout(20000),
    headers: { 'content-type': 'application/json' }, body: JSON.stringify(data)
  });
  assert(response.ok, route);
  return response.json();
}

async function rpc(method, params = {}) {
  const reply = await call('json_rpc', { jsonrpc: '2.0', id: 1, method, params });
  assert(!reply.error && reply.result?.status === 'OK', method);
  return reply.result;
}

async function chain(name, exercise) {
  const child = spawn(binary, ['--regtest', '--offline', '--keep-fakechain', '--fixed-difficulty=1',
    '--non-interactive', '--no-zmq', '--no-igd', '--hide-my-port', '--disable-dns-checkpoints',
    '--rpc-bind-ip=127.0.0.1', '--rpc-bind-port=18481', '--p2p-bind-ip=127.0.0.1',
    '--p2p-bind-port=18482', '--data-dir=' + path.resolve(name), '--log-file=' + path.resolve(name + '.log')],
    { stdio: 'ignore' });
  const exited = once(child, 'exit');
  try {
    const limit = Date.now() + 30000;
    let info;
    while (!info) {
      assert(Date.now() < limit && child.exitCode === null && child.signalCode === null, 'Fakechain startup');
      info = await rpc('get_info').catch(() => undefined);
      if (!info) await sleep(150);
    }
    assert.equal(info.nettype, 'fakechain');
    assert.equal(info.outgoing_connections_count + info.incoming_connections_count, 0);
    await exercise();
  } finally {
    child.kill('SIGTERM');
    assert.equal((await exited)[0], 0);
  }
}

async function identity() {
  const wallet = await monero.createWalletFull(options);
  try {
    return { address: await wallet.getPrimaryAddress(), key: await wallet.getPrivateSpendKey() };
  } finally { await wallet.close(); }
}

async function scan(owner, fn) {
  const wallet = await monero.createWalletFull({ ...options, restoreHeight: 0, privateSpendKey: owner.key });
  try {
    assert((await wallet.getPrimaryAddress()) === owner.address, 'Restore mismatch');
    await wallet.setDaemonConnection(endpoint, false);
    await wallet.sync();
    return await fn(wallet);
  } finally { await wallet.close(); }
}

async function mine(n, owner) {
  const result = await rpc('generateblocks', { amount_of_blocks: n, wallet_address: owner.address });
  assert.equal(result.blocks.length, n);
}

function signed(tx) {
  const hex = tx.getFullHex();
  assert(typeof hex === 'string' && /^[a-f0-9]+$/.test(hex));
  return { id: tx.getHash(), hex, fee: tx.getFee() };
}

async function prepare(from, ...recipients) {
  return scan(from, async wallet => signed(await wallet.createTx({
    accountIndex: 0, destinations: recipients.map(({ address }) => ({ address, amount })),
    relay: false, canSplit: false
  })));
}

async function submit(tx) {
  return call('send_raw_transaction', { tx_as_hex: tx.hex, do_not_relay: false });
}

async function confirmed(tx) {
  const result = await call('get_transactions', { txs_hashes: [tx.id], decode_as_json: true });
  assert.equal(result.status, 'OK');
  assert.equal(result.txs?.length, 1);
  const row = result.txs[0];
  assert(row.tx_hash === tx.id && !row.in_pool && row.block_height > 0);
  return { height: row.block_height, indices: row.output_indices, decoded: JSON.parse(row.as_json) };
}

function absoluteOffsets(input) {
  let total = 0;
  assert(input.key.amount === 0 && input.key.key_offsets.length === 16);
  return input.key.key_offsets.map((step, i) => {
    assert(Number.isSafeInteger(step) && step >= (i ? 1 : 0));
    total += step;
    assert(Number.isSafeInteger(total));
    return total;
  });
}

async function lookupOutputs(indices) {
  const lookup = await call('get_outs', { get_txid: true,
    outputs: indices.map(index => ({ amount: 0, index })) });
  assert.equal(lookup.status, 'OK');
  assert.equal(lookup.outs.length, indices.length);
  for (const output of lookup.outs) {
    assert(output.unlocked && [output.key, output.mask, output.txid].every(
      field => typeof field === 'string' && /^[a-f0-9]{64}$/.test(field)));
  }
  return lookup.outs;
}

async function exercise() {
  // Deliberately grant the fixture the entire spend key. A real two-party
  // protocol has strictly less signing authority before any disclosure.
  const funder = await identity(), escrow = await identity(), returned = await identity();
  const competitor = await identity(), miner = await identity();
  let funding, unrelated, baseHeight;
  await chain('base', async () => {
    await mine(160, funder);
    await mine(90, competitor);
    funding = await prepare(funder, escrow);
    // Cover either randomized position of the funding output with an unlocked
    // transaction output on B. A locked coinbase would confound the comparison.
    unrelated = await prepare(competitor, miner, funder, await identity());
    assert.equal((await rpc('get_info')).tx_pool_size, 0);
    baseHeight = (await rpc('get_info')).height;
  });
  // Copy the closed fakechain database only. Both branches use the exact same
  // signed deposit at the same height, with one different preceding block.
  for (const branch of ['A', 'B']) fs.cpSync('base', branch, { recursive: true });
  const rows = [];
  let firstRefund, firstRing, firstMembers, firstIndices;
  let changedRingMembers = 0;
  for (const branch of ['A', 'B']) {
    await chain(branch, async () => {
      assert.equal((await rpc('get_info')).height, baseHeight);
      if (branch === 'B') assert.equal((await submit(unrelated)).status, 'OK');
      await mine(1, miner);
      const prior = branch === 'B' ? await confirmed(unrelated) : null;
      assert.equal((await submit(funding)).status, 'OK');
      await mine(12, miner);
      const deposit = await confirmed(funding);
      const index = await scan(escrow, async wallet => {
        assert.equal(await wallet.getUnlockedBalance(), amount);
        const outputs = await wallet.getOutputs();
        assert.equal(outputs.length, 1);
        assert(outputs[0].getTx().getHash() === funding.id);
        return Number(outputs[0].getIndex());
      });
      assert(Number.isSafeInteger(index) && deposit.indices.includes(index));
      const [current] = await lookupOutputs([index]);
      assert(current.txid === funding.id);
      if (branch === 'B') {
        assert.equal(deposit.height, rows[0].height);
        const oldIndex = rows[0].index;
        assert(index > oldIndex && !firstRing.includes(index));
        assert(prior.indices.length >= 3 && prior.indices.includes(oldIndex));
        assert.equal(index - oldIndex, prior.indices.length);
        // All 16 inputs to ring verification must still exist and be unlocked.
        // The same deposit's change output can also be sampled as a decoy.
        // Attribute every changed member to that exact transaction and verify
        // its new position. No other member may change.
        const members = await lookupOutputs(firstRing);
        for (const [i, member] of members.entries()) {
          const original = firstMembers[i];
          const pos = firstIndices.indexOf(firstRing[i]);
          if (pos === -1) {
            assert(member.key === original.key && member.mask === original.mask);
            continue;
          }
          assert(prior.indices.includes(firstRing[i]));
          assert(member.txid === unrelated.id && original.txid === funding.id);
          assert(member.key !== original.key && member.mask !== original.mask);
          const newIndex = deposit.indices[pos];
          assert.equal(newIndex, firstRing[i] + prior.indices.length);
          const [moved] = await lookupOutputs([newIndex]);
          assert(moved.txid === funding.id && moved.key === original.key && moved.mask === original.mask);
          assert.equal(moved.height, member.height + 1);
          if (firstRing[i] === oldIndex) assert.equal(newIndex, index);
          ++changedRingMembers;
        }
        assert(changedRingMembers === 1 || changedRingMembers === 2);
        assert.equal((await rpc('get_info')).tx_pool_size, 0);
        const attempt = await submit(firstRefund);
        assert.equal(attempt.status, 'Failed');
        assert.equal(attempt.invalid_input, true);
        assert(!attempt.fee_too_low && !attempt.double_spend);
        assert.equal((await rpc('get_info')).tx_pool_size, 0);
      }
      const refund = await scan(escrow, async wallet => {
        const sweeps = await wallet.sweepUnlocked({ accountIndex: 0, address: returned.address, relay: false });
        assert.equal(sweeps.length, 1);
        return signed(sweeps[0]);
      });
      assert(refund.fee > 0n && refund.fee < amount);
      if (branch === 'A') firstRefund = refund;
      assert.equal((await submit(refund)).status, 'OK');
      await mine(12, miner);
      const spend = await confirmed(refund);
      assert.equal(spend.decoded.vin.length, 1);
      const ring = absoluteOffsets(spend.decoded.vin[0]);
      assert(ring.includes(index));
      if (branch === 'A') {
        assert.equal(deposit.indices.length, 2);
        firstIndices = deposit.indices;
        firstRing = ring;
        firstMembers = await lookupOutputs(ring);
      }
      await scan(escrow, async wallet => assert.equal(await wallet.getBalance(), 0n));
      await scan(returned, async wallet => assert.equal(await wallet.getUnlockedBalance(), amount - refund.fee));
      rows.push({ branch, height: deposit.height, index, ringSize: ring.length, fee: String(refund.fee) });
    });
  }
  console.log(JSON.stringify({ fundingBytesIdentical: true, branches: rows, firstRefundOnB: 'invalid_input',
    changedRingMembers, allMembersUnlocked: true, freshSweepsRecoveredNetAmounts: true,
    unilateralRecoveryDemonstrated: false }));
}

try {
  await exercise();
  process.exit(0);
} catch (error) {
  // Keep wallet material, transaction bodies and RPC error payloads out of logs.
  console.error('Refund position probe failed', error.code || error.name,
    error.stack?.split('\n').filter(line => line.includes(script)).slice(0, 3).join('\n'));
  process.exit(1);
}
