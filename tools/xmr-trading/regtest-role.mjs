// Offline test participant. Only accepts the disposable fakechain adapter.
// A trusted controller still simulates the Qortal chain and routes public data.
import assert from 'node:assert/strict';
import { randomBytes, hkdfSync } from 'node:crypto';
import { createRequire } from 'node:module';
import os from 'node:os';
import path from 'node:path';
import { digest, journal } from './regtest-journal.mjs';

assert.equal(process.ppid, 1);
assert.deepEqual(Object.keys(os.networkInterfaces()), ['lo']);
assert(process.send);
const require = createRequire(path.join(process.argv[2], 'package.json'));
const { ed25519, x25519 } = require('@noble/curves/ed25519');
const { bytesToNumberLE, numberToBytesLE } = require('@noble/curves/abstract/utils');
const { base58xmr } = require('@scure/base');
const { keccak_256 } = require('@noble/hashes/sha3');
const hex = data => Buffer.from(data).toString('hex');
const encode = n => hex(numberToBytesLE(n, 32));
const { BASE, ZERO } = ed25519.ExtendedPoint;
const order = ed25519.CURVE.n;
function field(value, length = 32) {
  assert(typeof value === 'string' && value.length === length * 2 && /^[0-9a-f]+$/.test(value));
  assert(!/^0+$/.test(value));
  return Buffer.from(value, 'hex');
}
function address(spend, view) {
  // wallet2 uses the mainnet prefix for offline fakechain.
  const payload = Buffer.concat([Buffer.of(18), spend.toRawBytes(), view.toRawBytes()]);
  return base58xmr.encode(Buffer.concat([payload, keccak_256(payload).slice(0, 4)]));
}
function publicPart(s) {
  return { role: s.role, signing: hex(ed25519.getPublicKey(field(s.signingSeed))),
    spend: hex(ed25519.getPublicKey(field(s.seed))),
    commitment: digest(field(s.seed)), view: hex(x25519.getPublicKey(field(s.viewSeed))) };
}
function joint(s) {
  const local = publicPart(s);
  const remote = s.peer;
  const other = ed25519.ExtendedPoint.fromHex(field(remote.spend));
  assert(other.isTorsionFree() && !other.equals(ZERO) && other.toHex() === remote.spend);
  const spend = other.add(ed25519.ExtendedPoint.fromHex(local.spend));
  assert(!spend.equals(ZERO));
  const shared = x25519.getSharedSecret(field(s.viewSeed), field(remote.view));
  const bytes = hkdfSync('sha256', shared, field(s.id), 'qortal/regtest/view/v1', 64);
  const view = 1n + bytesToNumberLE(new Uint8Array(bytes)) % (order - 1n);
  return { address: address(spend, BASE.multiply(view)), privateViewKey: encode(view), spend };
}
function fields(offer) {
  return [offer.role, offer.signing, offer.spend, offer.commitment, offer.view];
}
function transcript(s, role) {
  const local = publicPart(s);
  const [buyer, seller] = s.role === 'buyer' ? [local, s.peer] : [s.peer, local];
  return Buffer.from(JSON.stringify(['qortal/regtest/matched/v1', role, s.id, fields(buyer), fields(seller),
    s.address, s.buyerReturn, s.sellerReceive, s.amount, s.maxFee, ...s.lock]));
}

let store, receipt, transport, monero, profile;
async function scan(keys, action) {
  // No RPC URL from a participant. The adapter and mock Core both verify fakechain.
  await transport.probeCore(profile);
  const wallet = await monero.createWalletFull({
    networkType: monero.MoneroNetworkType.MAINNET, regtest: true, restoreHeight: 0,
    proxyToWorker: false, ...keys,
  });
  try {
    await wallet.setDaemonConnection(transport.coreUrl(profile), false);
    await wallet.sync();
    return await action(wallet);
  } finally {
    await wallet.close();
  }
}
async function observe(s) {
  const { address, privateViewKey } = joint(s);
  assert(address === s.address);
  return scan({ primaryAddress: address, privateViewKey }, async wallet => {
    assert(await wallet.getPrimaryAddress() === address && await wallet.isViewOnly());
    const tx = await wallet.getTx(s.txid);
    assert(tx?.getHash() === s.txid && tx.getIsConfirmed() && tx.getIsIncoming());
    assert(!tx.getIsLocked() && !tx.getIsDoubleSpendSeen());
    assert(tx.getIncomingAmount() === BigInt(s.amount) && await wallet.getUnlockedBalance() === BigInt(s.amount));
    const depth = tx.getNumConfirmations();
    assert(Number.isSafeInteger(depth) && depth >= 10);
    return [s.txid, digest(address), s.amount, String(depth), 'true'];
  });
}
function spendKeys(s) {
  // A signature proves knowledge of the advertised spend key. Only at
  // disclosure can this SHA-256 AT's witness be checked against that key.
  const witness = field(s.witness);
  assert(digest(witness) === s.peer.commitment && hex(ed25519.getPublicKey(witness)) === s.peer.spend);
  const { address, privateViewKey, spend } = joint(s);
  const scalar = seed => ed25519.utils.getExtendedPublicKey(seed).scalar;
  const combined = (scalar(field(s.seed)) + scalar(witness)) % order;
  assert(BASE.multiply(combined).equals(spend) && address === s.address);
  return { primaryAddress: address, privateViewKey, privateSpendKey: encode(combined) };
}
function save(s, stage) {
  receipt = store.write({ ...s, stage }, receipt);
}
function fundingMessage(s, role) {
  return Buffer.from(JSON.stringify(['qortal/regtest/funding/v1', role, digest(transcript(s, 'matched')), s.txid]));
}

let checked, armedHere = false;
async function dispatch(kind, data) {
  if (kind === 'open') {
    assert(!store && ['buyer', 'seller'].includes(data.role));
    field(data.id);
    store = journal(process.cwd(), data.role, data.id, field(data.key));
    if (data.profile) {
      profile = data.profile;
      transport = require(path.resolve('..', 'monero-core-transport.js'));
      monero = createRequire(path.join(process.argv[2], 'electron/package.json'))('monero-ts');
      transport.installCoreTransport(monero, profile);
      await transport.probeCore(profile);
    }
    receipt = data.receipt;
    if (!receipt) {
      const { id, role, buyerReturn, sellerReceive } = data;
      assert(buyerReturn !== sellerReceive);
      for (const dest of [buyerReturn, sellerReceive]) {
        const raw = base58xmr.decode(dest);
        assert(raw.length === 69 && raw[0] === 18 && hex(raw.slice(-4)) === hex(keccak_256(raw.slice(0, 65)).slice(0, 4)));
      }
      save({ id, role, buyerReturn, sellerReceive, amount: '100000000001', maxFee: '10000000000',
        signingSeed: hex(randomBytes(32)), seed: hex(randomBytes(32)), viewSeed: hex(randomBytes(32)) }, 'created');
    }
    const current = store.read(receipt);
    assert(current.buyerReturn === data.buyerReturn && current.sellerReceive === data.sellerReceive);
    return publicPart(current);
  }
  const s = store.read(receipt);
  if (kind === 'pair') {
    assert(s.stage === 'created' && data.role === (s.role === 'seller' ? 'buyer' : 'seller'));
    const local = publicPart(s);
    for (const k of ['signing', 'spend', 'commitment', 'view']) {
      field(data[k]);
      assert(data[k] !== local[k]);
    }
    const keys = [local.spend, local.signing, data.spend, data.signing];
    assert(new Set(keys).size === keys.length);
    const signing = ed25519.ExtendedPoint.fromHex(field(data.signing));
    assert(signing.isTorsionFree() && !signing.equals(ZERO) && signing.toHex() === data.signing);
    s.peer = data;
    s.address = joint(s).address;
    save(s, 'paired');
    return s.address;
  }
  if (kind === 'sign') {
    assert(s.stage === 'paired' && Array.isArray(data) && data.length === 5);
    const [qort, xmr, deadline, at, program] = data;
    assert(qort === '100000000' && xmr === s.amount && deadline === '24' && /^[1-9A-HJ-NP-Za-km-z]{30,36}$/.test(at));
    field(program);
    s.lock = data;
    // The one-time spend seed may be published. Authenticate the terms
    // separately under a trade signing key which is never disclosed.
    const message = transcript(s, s.role);
    s.signature = { proof: hex(ed25519.sign(message, field(s.seed))),
      agreement: hex(ed25519.sign(message, field(s.signingSeed))) };
    save(s, 'signed');
    return s.signature;
  }
  if (kind === 'accept') {
    assert(s.stage === 'signed');
    const message = transcript(s, s.peer.role);
    assert(ed25519.verify(field(data.proof, 64), message, field(s.peer.spend), { zip215: false }));
    assert(ed25519.verify(field(data.agreement, 64), message, field(s.peer.signing), { zip215: false }));
    s.peerSignature = data;
    save(s, 'agreed');
    return digest(transcript(s, 'matched'));
  }
  if (kind === 'pin') {
    assert(s.stage === 'agreed');
    field(data);
    s.txid = data;
    s.fundingSignature = hex(ed25519.sign(fundingMessage(s, s.role), field(s.signingSeed)));
    save(s, 'draft');
    return s.fundingSignature;
  }
  if (kind === 'pinPeer') {
    assert(s.stage === 'draft');
    assert(ed25519.verify(field(data, 64), fundingMessage(s, s.peer.role), field(s.peer.signing), { zip215: false }));
    s.peerFundingSignature = data;
    save(s, 'pinned');
    return true;
  }
  if (kind === 'observe') {
    assert(s.stage === 'pinned' && ['ready', 'disclose', 'prepare'].includes(data));
    const result = await observe(s);
    checked = { purpose: data, time: performance.now() };
    return result;
  }
  if (kind === 'disclose') {
    assert(s.stage === 'pinned' && checked?.purpose === kind && performance.now() - checked.time < 30000 && data.role === s.role && data.txid === s.txid);
    const height = data.height;
    assert(Number.isSafeInteger(height) && height > 0);
    assert(s.role === 'buyer' ? height + 2 < Number(s.lock[2]) : height + 1 >= Number(s.lock[2]));
    save(s, 'disclosed');
    return s.seed;
  }
  if (kind === 'prepare') {
    assert(s.stage === 'pinned' && checked?.purpose === kind && performance.now() - checked.time < 30000 && data.txid === s.txid);
    assert(data.mode === (s.role === 'seller' ? '2' : '3') && Number.isSafeInteger(data.depth) && data.depth >= 3);
    s.witness = data.witness;
    const destination = s.role === 'seller' ? s.sellerReceive : s.buyerReturn;
    s.sweep = await scan(spendKeys(s), async wallet => {
      assert(await wallet.getPrimaryAddress() === s.address && await wallet.getUnlockedBalance() === BigInt(s.amount));
      const txs = await wallet.sweepUnlocked({ address: destination, accountIndex: 0, relay: false });
      assert(txs.length === 1);
      const tx = txs[0];
      const fee = tx.getFee();
      assert(fee > 0n && fee <= BigInt(s.maxFee) && fee < BigInt(s.amount));
      const metadata = tx.getMetadata();
      assert(typeof metadata === 'string' && metadata.length);
      return { id: tx.getHash(), fee: String(fee), blobHash: digest(Buffer.from(tx.getFullHex(), 'hex')), metadata };
    });
    save(s, 'prepared');
    return s.sweep.blobHash;
  }
  if (kind === 'arm') {
    assert(s.stage === 'prepared' && data === s.sweep.blobHash);
    await observe(s);
    // Acknowledge the durable intent before the first network side effect.
    // After a crash in this state we reconcile by hash, never blindly retry.
    save(s, 'relaying');
    armedHere = true;
    return true;
  }
  if (kind === 'relay') {
    assert(armedHere && s.stage === 'relaying' && data === s.sweep.blobHash);
    armedHere = false;
    await scan(spendKeys(s), async wallet => {
      assert(await wallet.relayTx(s.sweep.metadata) === s.sweep.id);
    });
    return true;
  }
  if (kind === 'confirm') {
    assert(s.stage === 'relaying');
    await scan(spendKeys(s), async wallet => {
      const tx = await wallet.getTx(s.sweep.id);
      assert(tx?.getIsOutgoing() && tx.getIsConfirmed() && tx.getFee() === BigInt(s.sweep.fee));
      assert(await wallet.getBalance() === 0n);
    });
    save(s, 'confirmed');
    return { id: s.sweep.id, fee: s.sweep.fee };
  }
  throw Error('Unsupported role request');
}

// Never forward SDK exceptions, raw wallet metadata or internal state over IPC.
let active = false;
process.on('message', async ({ kind, data }) => {
  if (active) process.exit(2);
  active = true;
  try {
    const value = await dispatch(kind, data);
    process.send({ value, receipt });
  } catch {
    process.send({ error: true });
    process.exitCode = 1;
    process.disconnect();
  } finally {
    active = false;
  }
});
