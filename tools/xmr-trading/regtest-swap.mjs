// Private fakechain exercise only. The controller routes observations to a shared
// synthetic Qortal chain. Each Monero wallet has a separate process and store.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import fs from 'node:fs';
import { participant } from './regtest-participant.mjs';
import os from 'node:os';
import path from 'node:path';
import { createInterface } from 'node:readline';
import { once } from 'node:events';

const hash = data => createHash('sha256').update(data).digest('hex');

export async function startSwap({ scenario, core, hub, classpath, dir, session, buyerReturn, sellerReceive }) {
  assert.equal(process.pid, 1);
  assert.deepEqual(Object.keys(os.networkInterfaces()), ['lo']);
  assert(['claim', 'refund'].includes(scenario));
  const id = randomBytes(32).toString('hex');
  const config = { dir, id, hub, session, buyerReturn, sellerReceive };
  const buyer = participant({ ...config, role: 'buyer' });
  const seller = participant({ ...config, role: 'seller' });
  const parties = [buyer, seller];
  const [claim, refund] = await Promise.all(parties.map(p => p.start()));
  const address = await buyer.request('pair', refund);
  assert.equal(address, await seller.request('pair', claim));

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
  java.stdin.write([claim.commitment, refund.commitment, hash(address)].join('\n') + '\n');
  const [prefix, action, ...lock] = await read();
  assert.deepEqual([prefix, action], ['SWAP', 'LOCKED']);
  const signatures = await Promise.all(parties.map(p => p.request('sign', lock)));
  assert.equal(await buyer.request('accept', signatures[1]), await seller.request('accept', signatures[0]));
  console.log('Separate actors agreed on the joint address, recipients, fee limit and locked AT');

  async function pinDraft(txid) {
    const pins = await Promise.all(parties.map(p => p.request('pin', txid)));
    await Promise.all(parties.map((p, i) => p.request('pinPeer', pins[1 - i])));
    java.stdin.write(txid + '\n');
    assert.deepEqual(await read(), ['SWAP', 'PINNED']);
  }

  async function settle({ monero, endpoint, draft, payment, receiver, sender, bridge, events, waitFor, mine }) {
    const amount = BigInt(payment.amountAtomic);
    const txid = draft.txId;
    // Crash both signers and discard their in-memory views after funding.
    const restored = await Promise.all(parties.map(p => p.start()));
    assert.deepEqual(restored, [claim, refund]);
    console.log('Restored both encrypted role journals after funding');
    async function observe(p, purpose) {
      const observation = await p.request('observe', purpose);
      assert.equal(observation[0], txid);
      assert.equal(observation[1], hash(address));
      assert.equal(observation[2], payment.amountAtomic);
      assert(Number(observation[3]) >= 10);
      return observation.join('\n') + '\n';
    }
    // The fakechain bridge serializes its wallet requests.
    const buyerView = await observe(buyer, 'ready');
    const sellerView = await observe(seller, 'ready');
    java.stdin.write(buyerView + sellerView);
    assert.deepEqual(await read(), ['SWAP', 'BEFORE_DISCLOSURE']);
    const claimPath = scenario === 'claim';
    const revealer = claimPath ? buyer : seller;
    const recipient = claimPath ? seller : buyer;
    java.stdin.write(await observe(revealer, 'disclose'));
    const [, request, role, height] = await read();
    assert.equal(request, 'REQUEST');
    assert.equal(role, claimPath ? 'buyer' : 'seller');
    const opening = await revealer.request('disclose', { txid, role, height: Number(height) });
    java.stdin.write(opening + '\n');
    await revealer.stop();
    assert.deepEqual(await read(), ['SWAP', 'RECHECK']);
    java.stdin.end(await observe(recipient, 'prepare'));
    const [, result, mode, witness, depth] = await read();
    assert.equal(result, 'RESULT');
    assert.equal(mode, claimPath ? '2' : '3');
    assert.equal((await exited)[0], 0);
    const blobHash = await recipient.request('prepare', { mode, txid, witness, depth: Number(depth) });
    bridge.stdin.write('sweep ' + blobHash + '\n');
    await waitFor(() => events.includes('SWEEP_PINNED'), 3000);
    // Recovery must relay the original saved transaction, never build another.
    await recipient.start();
    await recipient.request('arm', blobHash);
    await assert.rejects(recipient.request('relay', blobHash), /refused relay/);
    await waitFor(() => events.includes('SWEEP_REPLY_WITHHELD'), 3000);
    await mine(12);
    await recipient.start();
    const { id, fee } = await recipient.request('confirm');
    await recipient.stop();
    console.log('Recovered pinned sweep across signer restarts before relay and confirmation');
    const destination = claimPath ? receiver : sender;
    const wallet = await monero.createWalletFull({ networkType: monero.MoneroNetworkType.MAINNET, regtest: true,
      restoreHeight: 0, proxyToWorker: false, privateSpendKey: destination.privateSpendKey });
    try {
      await wallet.setDaemonConnection(endpoint, false);
      await wallet.sync();
      const tx = await wallet.getTx(id);
      assert(tx?.getIsIncoming() && tx.getIsConfirmed() && !tx.getIsLocked());
      assert.equal(tx.getIncomingAmount() + BigInt(fee), amount);
      if (claimPath) assert.equal(await wallet.getBalance(), amount - BigInt(fee));
    } finally {
      await wallet.close();
    }
    assert.equal(events.filter(e => e === 'MATCHED_SWEEP').length, 1);
    assert.equal(events.filter(e => e === 'REQUEST RELAY').length, 3);
    console.log('Verified QORT and XMR', scenario, 'net XMR atomic units', String(amount - BigInt(fee)),
      'sweep fee', fee);
  }

  return { address, pinDraft, settle };
}
