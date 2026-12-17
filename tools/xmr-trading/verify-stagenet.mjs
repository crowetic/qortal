// Read-only test with a disposable joint address. Usage:
// node tools/xmr-trading/verify-stagenet.mjs /path/to/Qortal-Hub ~/qortal-testnet
// Requires the trading testnet Core and a trusted Hub checkout with Electron dependencies.
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import fs from 'node:fs';
import { createRequire } from 'node:module';
import os from 'node:os';
import path from 'node:path';
import { Worker, isMainThread, parentPort, workerData } from 'node:worker_threads';

const genesis = 'HfwvR77ewwFjmfkwokaNRwnDCjbAeL1dzW4tSojsfY83eNZJ1gS7ERYJcckZ9azG8zZFhE6AdGwdTrLQiMh6ahVFi7Z9u4GPoztzDnEciEwC9RtZGZE8BqnDkXsp7A2DQ7RMEiX46uvANGHPCQ2jH2GysV87g1sCRA6FUJaiJPnPWpv';
const base = 'http://127.0.0.1:63391';
const hub = path.resolve(process.argv[2] || '../Qortal-Hub');
const require = createRequire(path.join(hub, 'electron/package.json'));

async function checkNode() {
  async function get(route) {
    const response = await fetch(base + route, { redirect: 'error', signal: AbortSignal.timeout(7000) });
    assert(response.ok);
    return response.json();
  }
  const info = await get('/admin/info');
  assert(info.isTestNet === true && info.moneroNetwork === 'stagenet' && info.testnetGenesisSignature === genesis,
    'Wrong trading network');
  assert((await get('/blocks/byheight/1')).signature === genesis, 'Unexpected genesis');
  const status = await get('/admin/status');
  const block = await get('/blocks/last');
  const age = Date.now() - block.timestamp;
  assert(status.isSynchronizing === false && status.numberOfConnections > 0 && status.height > 1 &&
    age >= -120000 && age < 15 * 60000, 'Wait for an active, synchronized Core');
  return status.height;
}

function disposableView() {
  // Discard both random spend seeds. No signing key is passed to either scanner.
  const lib = createRequire(path.join(hub, 'package.json'));
  const { ed25519 } = lib('@noble/curves/ed25519');
  const { keccak_256 } = lib('@noble/hashes/sha3');
  const { base58xmr } = lib('@scure/base');
  const { numberToBytesLE } = lib('@noble/curves/abstract/utils');
  const point = () => ed25519.utils.getExtendedPublicKey(randomBytes(32));
  const spend = point().point.add(point().point);
  const view = point();
  const payload = Buffer.concat([Buffer.of(24), spend.toRawBytes(), view.pointBytes]);
  return {
    primaryAddress: base58xmr.encode(Buffer.concat([payload, keccak_256(payload).slice(0, 4)])),
    privateViewKey: Buffer.from(numberToBytesLE(view.scalar, 32)).toString('hex'),
  };
}

async function scan({ transportFile, keyFile, view, restore }) {
  const transport = require(transportFile);
  const session = { port: 63391, session: randomBytes(16).toString('hex'),
    key: fs.readFileSync(keyFile, 'utf8').trimEnd() };
  assert(/^[0-9a-f]{64}$/.test(session.key));
  const info = await transport.probeCore(session);
  assert(info.synchronized === true && info.height > 32 && !info.busy_syncing && !info.offline);
  const sdk = require('monero-ts');
  transport.installCoreTransport(sdk, session);
  const request = sdk.HttpClient.request;
  let hashes = 0, blocks = 0;
  sdk.HttpClient.request = async req => {
    const route = req.uri.slice(base.length);
    assert(['/json_rpc', '/gethashes.bin', '/getblocks.bin', '/get_transaction_pool_hashes.bin'].includes(route));
    if (route === '/json_rpc') assert(['get_version', 'get_info'].includes(JSON.parse(req.body).method));
    const response = await request(req);
    if (route === '/gethashes.bin') hashes++;
    if (route === '/getblocks.bin') blocks++;
    return response;
  };
  const start = restore ?? info.height - 20;
  const wallet = await sdk.createWalletFull({ ...view, networkType: sdk.MoneroNetworkType.STAGENET,
    restoreHeight: start, proxyToWorker: false });
  try {
    assert(await wallet.isViewOnly() && await wallet.getPrimaryAddress() === view.primaryAddress);
    await wallet.setDaemonConnection(base, false);
    await wallet.sync();
    const height = await wallet.getHeight();
    assert(hashes > 0 && blocks > 0 && height >= info.height && await wallet.getBalance() === 0n);
    return { height, start, hashes, blocks };
  } finally {
    await wallet.close();
  }
}

async function runScanner(data) {
  const worker = new Worker(new URL(import.meta.url), { workerData: data, argv: [hub], stdout: true, stderr: true });
  try {
    return await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(Error('Scan timeout')), 240000);
      worker.once('message', result => {
        clearTimeout(timer);
        if (result.error) reject(Error(result.error));
        else resolve(result);
      });
      worker.once('error', () => { clearTimeout(timer); reject(Error('Scanner failed')); });
      worker.once('exit', () => { clearTimeout(timer); reject(Error('Scanner stopped')); });
    });
  } finally {
    await worker.terminate();
  }
}

async function run() {
  const directory = path.resolve(process.argv[3] || path.join(os.homedir(), 'qortal-testnet'));
  const keyFile = path.join(directory, 'monero-stagenet.key');
  const stat = fs.lstatSync(keyFile);
  assert(stat.isFile() && stat.uid === process.getuid() && !(stat.mode & 0o077) && stat.size <= 66,
    'Expected owner-only local transport key');
  const height = await checkNode();
  console.log('Trading testnet confirmed at Qortal height', height);
  const ts = require('typescript');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'qortal-xmr-view-'));
  const transportFile = path.join(dir, 'transport.cjs');
  try {
    const source = fs.readFileSync(path.join(hub, 'electron/src/monero-core-transport.ts'), 'utf8');
    fs.writeFileSync(transportFile, ts.transpileModule(source,
      { compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2020 } }).outputText);
    const config = { keyFile, transportFile, view: disposableView() };
    const a = await runScanner(config);
    await checkNode();
    const b = await runScanner({ ...config, restore: a.start });
    assert(Math.abs(a.height - b.height) <= 3 && await checkNode() >= height);
    console.log('Successful wallet RPCs across two sessions:', a.hashes + b.hashes, 'hash batches,',
      a.blocks + b.blocks, 'block batches');
    console.log('Stagenet view-only scans from', a.start, 'reached', a.height, 'and', b.height);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

if (isMainThread) {
  run().catch(e => {
    const safe = ['daemon', 'network', 'wallet', 'ERR_ASSERTION', 'Scan timeout',
      'Wait for an active, synchronized Core', 'Wrong trading network', 'Unexpected genesis'];
    console.error('Read-only stagenet check failed.', safe.includes(e.message) ? e.message : e.code || e.name);
    process.exitCode = 1;
  });
} else {
  scan(workerData).then(result => parentPort.postMessage(result), e => {
    // No wallet, SDK or server error details cross the worker boundary.
    const code = ['daemon', 'network', 'ERR_ASSERTION'].includes(e.code) ? e.code : 'wallet';
    parentPort.postMessage({ error: code });
  });
}
