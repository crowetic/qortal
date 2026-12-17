// Run with node tools/xmr-trading/test-regtest-roles.mjs /path/to/Qortal-Hub
// These negative tests run without a daemon, RPC credentials or a network.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { digest, journal } from './regtest-journal.mjs';
import { participant } from './regtest-participant.mjs';

const hub = path.resolve(process.argv[2] || '../Qortal-Hub');
if (process.argv[3] !== '--isolated') {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'qortal-roles-'));
  try {
    const run = spawnSync('unshare', ['--user', '--map-root-user', '--net', '--pid', '--fork', '--kill-child',
      'sh', '-ec', 'ip link set lo up; exec "$@"', 'sh', process.execPath, fileURLToPath(import.meta.url),
      hub, '--isolated'], { cwd: tmp, stdio: 'inherit', timeout: 90000, killSignal: 'SIGKILL' });
    if (run.error) throw run.error;
    process.exitCode = run.status ?? 1;
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
} else {
  assert.equal(process.pid, 1);
  assert.deepEqual(Object.keys(os.networkInterfaces()), ['lo']);
  const hex = () => randomBytes(32).toString('hex');
  const fixtures = JSON.parse(fs.readFileSync(path.join(hub, 'src/lib/monero/fixtures/account-v1.json'))).cases;
  const [buyerReturn, sellerReceive] = fixtures.map(f => f.wallet.mainnet.address);
  const lock = ['100000000', '100000000001', '24', 'A'.repeat(34), hex()];
  const txid = hex();

  const key = randomBytes(32);
  const id = hex();
  const store = journal('.', 'buyer', id, key);
  const first = store.write({ private: txid });
  const raw = fs.readFileSync('trade');
  assert.equal(fs.statSync('trade').mode & 0o777, 0o600);
  assert(!raw.includes(txid));
  assert.throws(() => journal('.', 'seller', id, key).read(first));
  assert.throws(() => journal('.', 'buyer', hex(), key).read(first));
  assert.throws(() => journal('.', 'buyer', id, randomBytes(32)).read(first));
  assert.throws(() => store.write({}));
  fs.writeFileSync('trade.new', 'interrupted');
  const second = store.write({ private: txid, pending: true }, first);
  assert.throws(() => store.read(first));
  assert.throws(() => store.write({}, first));
  assert(store.read(second).pending);
  fs.writeFileSync('trade', raw);
  assert.throws(() => store.read(second));
  raw[raw.length - 1] ^= 1;
  fs.writeFileSync('trade', raw);
  assert.throws(() => store.read(digest(raw)));
  console.log('Encrypted journal rejected cross-role restore, wrong key, tampering and rollback');

  async function pair(test, overrides = {}) {
    const dir = fs.mkdtempSync('roles-');
    const defaults = { buyerReturn, sellerReceive, id: hex(), hub, dir };
    const buyer = participant({ ...defaults, role: 'buyer' });
    const seller = participant({ ...defaults, role: 'seller', ...overrides });
    try {
      const a = await buyer.start(), b = await seller.start();
      assert.deepEqual(Object.keys(a).sort(), ['commitment', 'role', 'signing', 'spend', 'view']);
      const address = await buyer.request('pair', b);
      assert.equal(address, await seller.request('pair', a));
      await test(buyer, seller, a, b, dir);
    } finally {
      await buyer.stop();
      await seller.stop();
    }
  }
  async function agree(buyer, seller) {
    const a = await buyer.request('sign', lock);
    const b = await seller.request('sign', lock);
    assert.equal(await buyer.request('accept', b), await seller.request('accept', a));
  }
  await pair(async (buyer, seller) => {
    await buyer.request('sign', lock);
    const signature = await seller.request('sign', [...lock.slice(0, -1), hex()]);
    await assert.rejects(buyer.request('accept', signature), /refused accept/);
  });
  await pair(async (buyer, seller) => {
    await buyer.request('sign', lock);
    const signature = await seller.request('sign', lock);
    await assert.rejects(buyer.request('accept', signature), /refused accept/);
  }, { buyerReturn: sellerReceive, sellerReceive: buyerReturn });
  await pair(async (buyer, seller) => {
    await buyer.request('sign', lock);
    const signature = await seller.request('sign', lock);
    signature.proof = signature.agreement;
    await assert.rejects(buyer.request('accept', signature), /refused accept/);
  });
  await pair(async (buyer, seller) => {
    await agree(buyer, seller);
    await buyer.request('pin', txid);
    const wrong = await seller.request('pin', hex());
    await assert.rejects(buyer.request('pinPeer', wrong), /refused pinPeer/);
  });
  await pair(async (buyer, seller, a, b, dir) => {
    await agree(buyer, seller);
    const old = fs.readFileSync(path.join(dir, 'buyer', 'trade'));
    const paid = await buyer.request('pin', txid);
    const seen = await seller.request('pin', txid);
    await buyer.request('pinPeer', seen);
    await seller.request('pinPeer', paid);
    assert.deepEqual(await buyer.start(), a);
    assert.deepEqual(await seller.start(), b);
    await assert.rejects(buyer.request('pin', txid), /refused pin/);
    await buyer.start();
    await assert.rejects(buyer.request('disclose', { role: 'buyer', height: 8, txid }), /refused disclose/);
    await assert.rejects(seller.request('prepare', { mode: '2', depth: 3, txid, witness: hex() }), /refused prepare/);
    fs.writeFileSync(path.join(dir, 'buyer', 'trade'), old);
    await assert.rejects(buyer.start(), /refused open/);
  });
  console.log('Separate roles rejected changed AT, recipients, proof, draft, replay and unscanned actions');
}
