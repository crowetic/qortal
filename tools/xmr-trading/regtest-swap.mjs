// Private fakechain exercise only. This harness plays BOTH parties and is
// deliberately trusted with synthetic shares. It is not an atomic swap.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import fs from 'node:fs';
import { createRequire } from 'node:module';
import os from 'node:os';
import path from 'node:path';
import { createInterface } from 'node:readline';
import { once } from 'node:events';

const hash = data => createHash('sha256').update(data).digest('hex');

export async function startSwap({ scenario, core, hub, classpath, dir }) {
  assert.equal(process.pid, 1);
  assert.deepEqual(Object.keys(os.networkInterfaces()), ['lo']);
  assert(['claim', 'refund'].includes(scenario));
  const require = createRequire(path.join(hub, 'package.json'));
  const { ed25519 } = require('@noble/curves/ed25519');
  const { bytesToNumberLE, numberToBytesLE } = require('@noble/curves/abstract/utils');
  const { base58xmr } = require('@scure/base');
  const { keccak_256 } = require('@noble/hashes/sha3');
  const scalar = () => 1n + bytesToNumberLE(randomBytes(64)) % (ed25519.CURVE.n - 1n);
  const encode = n => Buffer.from(numberToBytesLE(n, 32)).toString('hex');
  const point = n => ed25519.ExtendedPoint.BASE.multiply(n);
  const buyer = scalar(), seller = scalar(), view = scalar();
  const spend = point(buyer).add(point(seller));
  // wallet2 uses standard mainnet address prefixes inside offline regtest.
  const payload = Buffer.concat([Buffer.of(18), spend.toRawBytes(), point(view).toRawBytes()]);
  const address = base58xmr.encode(Buffer.concat([payload, keccak_256(payload).slice(0, 4)]));
  const joint = hash(address);
  const privateViewKey = encode(view);

  const repo = process.env.XMR_MAVEN_REPO || path.join(os.homedir(), '.m2/repository');
  const cp = [classpath, path.join(repo, 'junit/junit/4.13.2/junit-4.13.2.jar'),
    path.join(repo, 'org/hamcrest/hamcrest-core/1.3/hamcrest-core-1.3.jar')].join(path.delimiter);
  const resources = 'src/test/resources';
  fs.mkdirSync(path.join(dir, resources), { recursive: true });
  fs.copyFileSync(path.join(core, resources, 'test-chain-v2.json'), path.join(dir, resources, 'test-chain-v2.json'));
  const java = spawn('java', ['-cp', cp, 'org.qortal.controller.tradebot.MoneroRegtestSwap', scenario],
    { cwd: dir, env: { ...process.env, QORTAL_ISOLATED_SWAP: '1' }, stdio: ['pipe', 'pipe', 'inherit'] });
  java.stdin.on('error', () => {}); // exit and missing replies checked below
  const exited = once(java, 'exit');
  const lines = createInterface({ input: java.stdout })[Symbol.asyncIterator]();
  async function read() {
    for (;;) {
      const line = await lines.next();
      if (line.done) throw Error('Qortal exercise exited without a result');
      if (line.value.startsWith('SWAP ')) return line.value.split(' ');
    }
  }
  java.stdin.write([encode(buyer), encode(seller), joint].join('\n') + '\n');
  const locked = await read();
  assert.deepEqual(locked, ['SWAP', 'LOCKED', '100000000', '100000000001']);
  console.log('Matched QORT AT locked 1 QORT plus reserve. Both tradebot rows persisted');

  async function pinDraft(txid) {
    java.stdin.write(txid + '\n');
    assert.deepEqual(await read(), ['SWAP', 'PINNED']);
  }

  async function settle({ monero, endpoint, draft, payment, receiver, sender, bridge, events, waitFor, mine }) {
    const amount = BigInt(payment.amountAtomic);
    const config = { networkType: monero.MoneroNetworkType.MAINNET, regtest: true,
      restoreHeight: 0, proxyToWorker: false };
    async function scan(keys, action) {
      const wallet = await monero.createWalletFull({ ...config, ...keys });
      try {
        await wallet.setDaemonConnection(endpoint, false);
        await wallet.sync();
        return await action(wallet);
      } finally {
        await wallet.close();
      }
    }

    // No spend key during deposit detection. Bind by exact txid, stealth
    // output scan, amount, maturity and the intended shared address.
    const observe = () => scan({ primaryAddress: address, privateViewKey }, async wallet => {
      assert.equal(await wallet.getPrimaryAddress(), address);
      assert.equal(await wallet.isViewOnly(), true);
      const tx = await wallet.getTx(draft.txId);
      assert(tx?.getIsConfirmed() && tx.getIsIncoming() && !tx.getIsLocked() && !tx.getIsDoubleSpendSeen());
      assert.equal(tx.getIncomingAmount(), amount);
      assert.equal(await wallet.getUnlockedBalance(), amount);
      assert(tx.getNumConfirmations() >= 10);
      return tx.getNumConfirmations();
    });
    const observation = async () => {
      const depth = await observe();
      console.log('View-only scan confirmed the exact joint deposit, depth', depth);
      return [draft.txId, hash(address), String(amount), String(depth), 'true'].join('\n') + '\n';
    };
    java.stdin.write(await observation());
    assert.deepEqual(await read(), ['SWAP', 'BEFORE_DISCLOSURE']);
    java.stdin.write(await observation());
    assert.deepEqual(await read(), ['SWAP', 'RECHECK']);
    java.stdin.end(await observation());
    const [, result, mode, witness] = await read();
    assert.equal(result, 'RESULT');
    assert.equal(mode, scenario === 'claim' ? '2' : '3');
    assert.equal((await exited)[0], 0);
    const other = bytesToNumberLE(Buffer.from(witness, 'hex'));
    assert(point(other).equals(point(scenario === 'claim' ? buyer : seller)));
    const combined = (other + (scenario === 'claim' ? seller : buyer)) % ed25519.CURVE.n;
    assert(point(combined).equals(spend));
    const destination = scenario === 'claim' ? receiver : sender;
    const spendKeys = { primaryAddress: address, privateViewKey, privateSpendKey: encode(combined) };
    const sweep = await scan(spendKeys, async wallet => {
      assert.equal(await wallet.getPrimaryAddress(), address);
      assert.equal(await wallet.getUnlockedBalance(), amount);
      const txs = await wallet.sweepUnlocked({ address: destination.address, accountIndex: 0, relay: false });
      assert.equal(txs.length, 1);
      const tx = txs[0];
      const fee = tx.getFee();
      assert(fee > 0n && fee <= BigInt(payment.maxFeeAtomic) && fee < amount);
      bridge.stdin.write('sweep ' + hash(Buffer.from(tx.getFullHex(), 'hex')) + '\n');
      await waitFor(() => events.includes('SWEEP_PINNED'), 3000);
      assert.equal(await wallet.relayTx(tx), tx.getHash());
      return { id: tx.getHash(), fee };
    });
    await mine(12);
    await scan(spendKeys, async wallet => {
      assert.equal(await wallet.getBalance(), 0n);
      const tx = await wallet.getTx(sweep.id);
      assert(tx?.getIsOutgoing() && tx.getIsConfirmed());
      assert.equal(tx.getFee(), sweep.fee);
    });
    await scan({ privateSpendKey: destination.privateSpendKey }, async wallet => {
      const tx = await wallet.getTx(sweep.id);
      assert(tx?.getIsIncoming() && tx.getIsConfirmed() && !tx.getIsLocked());
      assert.equal(tx.getIncomingAmount() + sweep.fee, amount);
      if (scenario === 'claim') assert.equal(await wallet.getBalance(), amount - sweep.fee);
    });
    assert.equal(events.filter(e => e === 'MATCHED_SWEEP').length, 1);
    assert.equal(events.filter(e => e === 'REQUEST RELAY').length, 3);
    console.log('Verified QORT and XMR', scenario, 'net XMR atomic units', String(amount - sweep.fee),
      'sweep fee', String(sweep.fee));
  }

  return { address, pinDraft, settle };
}
