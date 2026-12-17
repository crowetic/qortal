// Linux integration test. Run after mvn package, with Hub's electron dependencies installed.
// XMR_MONEROD_PATH=/verified/monerod node tools/xmr-trading/verify-wallet-transport.mjs /path/to/Qortal-Hub
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import fs from 'node:fs';
import { createRequire } from 'node:module';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { Worker } from 'node:worker_threads';

const script = fileURLToPath(import.meta.url);
const core = path.resolve(path.dirname(script), '../..');
const hub = path.resolve(process.argv[2] || '../Qortal-Hub');
const binary = process.env.XMR_MONEROD_PATH;
assert(binary && path.isAbsolute(binary), 'Supply the verified Linux x64 monerod 0.18.5.5 path');
if (process.argv[3] !== '--isolated') {
  // Parent owns cleanup even on worker crashes. The PID namespace also tears down
  // the daemon and bridge if this run hits its deadline before normal shutdown.
  const sandbox = fs.mkdtempSync(path.join(os.tmpdir(), 'qortal-xmr-'));
  let run;
  try {
    run = spawnSync('unshare', ['--user', '--map-root-user', '--net', '--pid', '--fork', '--kill-child',
      'sh', '-ec', 'ip link set lo up; exec "$@"', 'sh', process.execPath, script, hub, '--isolated'],
      { cwd: sandbox, stdio: 'inherit', timeout: 300000, killSignal: 'SIGKILL' });
  } finally {
    fs.rmSync(sandbox, { recursive: true, force: true, maxRetries: 3 });
  }
  if (run.error) throw run.error;
  process.exit(run.status ?? 1);
}
assert.equal(process.pid, 1, 'Expected a private PID namespace');
assert.deepEqual(Object.keys(os.networkInterfaces()), ['lo'], 'Expected loopback-only networking');
assert.equal(createHash('sha256').update(fs.readFileSync(binary)).digest('hex'),
  'f3feea0d0263977d13e7239f9b016ce4e99ffd3e46443c0c64693966cef0fddc', 'Unexpected monerod binary');
const jars = fs.readdirSync(path.join(core, 'target')).filter(name => /^qortal-.*\.jar$/.test(name));
assert.equal(jars.length, 1, 'Build a single Core JAR and its test classes with mvn clean package');
const classpath = ['target/test-classes', 'target/' + jars[0]].map(p => path.join(core, p)).join(':');
const require = createRequire(path.join(hub, 'electron/package.json'));
const sdk = require.resolve('monero-ts');
assert.equal(require('./node_modules/monero-ts/package.json').version, '0.11.22');
const ts = require('typescript');
const workerCode = ts.transpileModule(fs.readFileSync(
  path.join(hub, 'electron/src/monero-wallet.worker.ts'), 'utf8'), {
  compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2020 },
}).outputText;
const fixtures = JSON.parse(fs.readFileSync(path.join(hub, 'src/lib/monero/fixtures/account-v1.json'))).cases;
const [sender, receiver] = fixtures.slice(0, 2).map(f => f.wallet.mainnet);
const dir = fs.mkdtempSync(path.join(process.cwd(), 'fixture-'));
const children = [];
const events = [];
let worker;
let status;
let sequence = 0;
let endpoint;
const authenticated = process.env.XMR_VERIFY_CORE_TRANSPORT === '1';
const token = randomBytes(32).toString('hex');
function session() {
  return { port: Number(new URL(endpoint).port), key: token, session: randomBytes(16).toString('hex') };
}

async function checkFakechain(profile) {
  const response = await fetch('http://127.0.0.1:' + profile.port + '/crosschain/xmr/v1/get_info', {
    redirect: 'error',
    headers: { 'X-Qortal-XMR-Key': profile.key, 'X-Qortal-XMR-Session': profile.session },
  });
  if (!response.ok || (await response.json()).nettype !== 'fakechain') throw new Error('Expected fakechain');
}

function start(command, args) {
  const child = spawn(command, args, { cwd: dir, stdio: ['pipe', 'pipe', 'ignore'] });
  children.push(child);
  child.on('error', () => events.push('PROCESS_FAILED'));
  child.stdin.on('error', () => events.push('PROCESS_FAILED'));
  return child;
}

async function waitFor(predicate, timeout = 90000) {
  const until = Date.now() + timeout;
  while (Date.now() < until) {
    assert(!events.some(e => ['PROCESS_FAILED', 'REJECTED_REPLAY', 'DAEMON_ERROR', 'UNSUPPORTED'].includes(e)),
      'Unexpected bridge event: ' + events.slice(-6).join(', '));
    assert(children.every(c => c.exitCode === null && c.signalCode === null), 'Fixture process exited');
    if (await predicate()) return;
    await sleep(150);
  }
  throw Error('Timeout, recent operations: ' + events.slice(-6).join(', '));
}

async function freePort() {
  const server = net.createServer();
  await new Promise((resolve, reject) => server.on('error', reject).listen(0, '127.0.0.1', resolve));
  const port = server.address().port;
  await new Promise(resolve => server.close(resolve));
  return port;
}

function command(kind, data = {}) {
  const id = ++sequence;
  return new Promise((resolve, reject) => {
    const caller = worker;
    const timer = setTimeout(fail, 90000);
    function cleanup() {
      caller.off('message', reply);
      caller.off('error', fail);
      caller.off('exit', fail);
      clearTimeout(timer);
    }
    function fail() {
      cleanup();
      reject(Error('Worker failed or timed out on ' + kind));
    }
    function reply(message) {
      if (message.id !== id) return;
      cleanup();
      if (message.error) reject(Error(kind + ':' + message.error));
      else resolve(message.result);
    }
    caller.once('exit', fail);
    caller.once('error', fail);
    caller.on('message', reply);
    caller.postMessage({ id, kind, data });
  });
}

async function open() {
  status = undefined;
  worker = new Worker(path.join(dir, 'worker.cjs'), {
    workerData: {
      core: authenticated ? session() : undefined,
      input: { network: 'stagenet', qortalAddress: 'Q' + 'a'.repeat(33),
        address: sender.address, privateSpendKey: sender.privateSpendKey, restoreHeight: 0 },
      directory: path.join(dir, 'wallet'), daemonUrl: endpoint, sdkPath: path.join(dir, 'adapter.cjs'),
    }, stdout: true, stderr: true,
  });
  worker.on('error', () => events.push('PROCESS_FAILED'));
  worker.stdout.resume();
  worker.stderr.resume();
  worker.on('message', message => { if (message.type === 'status') status = message.status; });
  return command('open');
}

try {
  fs.mkdirSync(path.join(dir, 'wallet'), { mode: 0o700 });
  fs.writeFileSync(path.join(dir, 'worker.cjs'), workerCode);
  if (authenticated) {
    // The fixture bridge verifies offline fakechain. Replace only the stagenet
    // handshake in this temporary copy, exercising the real SDK HTTP transport.
    const transport = ts.transpileModule(fs.readFileSync(
      path.join(hub, 'electron/src/monero-core-transport.ts'), 'utf8'), {
      compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2020 },
    }).outputText;
    fs.writeFileSync(path.join(dir, 'monero-core-transport.js'),
      transport + '\nexports.probeCore = ' + checkFakechain.toString());
  }
  // wallet2 uses mainnet-format keys for fakechain. The adapter changes network selection only.
  fs.writeFileSync(path.join(dir, 'adapter.cjs'), [
    'const sdk = require(' + JSON.stringify(sdk) + ');',
    'module.exports = {...sdk,',
    ' MoneroNetworkType: {...sdk.MoneroNetworkType, STAGENET: sdk.MoneroNetworkType.MAINNET},',
    ' createWalletFull: c => sdk.createWalletFull({...c, regtest:true}),',
    ' openWalletFull: c => sdk.openWalletFull({...c, regtest:true}) };',
  ].join('\n'));

  const port = await freePort();
  let p2p = await freePort();
  while (p2p === port) p2p = await freePort();
  const daemon = start(binary, ['--regtest', '--offline', '--keep-fakechain', '--fixed-difficulty=1',
    '--non-interactive', '--no-zmq', '--no-igd', '--hide-my-port', '--disable-dns-checkpoints',
    '--rpc-bind-ip=127.0.0.1', '--rpc-bind-port=' + port, '--p2p-bind-ip=127.0.0.1',
    '--p2p-bind-port=' + p2p, '--data-dir=' + dir + '/chain', '--log-file=' + dir + '/daemon.log']);
  daemon.stdout.resume();

  // Only the fixture controller knows the admin port. Never pass it to the worker.
  async function control(method, params = {}) {
    const response = await fetch('http://127.0.0.1:' + port + '/json_rpc', {
      method: 'POST', redirect: 'error', signal: AbortSignal.timeout(30000),
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }),
    });
    const rpc = await response.json();
    assert(response.ok && !rpc.error);
    return rpc.result;
  }
  await waitFor(() => control('get_info').then(r => r.nettype === 'fakechain', () => false), 30000);
  const bridge = start('java', ['-cp', classpath, 'org.qortal.crosschain.monero.MoneroRegtestBridge',
    String(port), ...(authenticated ? ['--authenticated'] : [])]);
  if (authenticated) bridge.stdin.write(token + '\n');
  createInterface({ input: bridge.stdout }).on('line', line => events.push(line));
  await waitFor(() => events.some(e => e.startsWith('READY ')), 15000);
  endpoint = 'http://127.0.0.1:' + events.find(e => e.startsWith('READY ')).split(' ')[1];
  if (authenticated) {
    await checkFakechain(session());
    console.log('Authenticated Hub transport enabled');
  } else {
    const info = await fetch(endpoint + '/get_info', { redirect: 'error' });
    assert.equal((await info.json()).nettype, 'fakechain');
  }
  const mine = count => control('generateblocks', { amount_of_blocks: count, wallet_address: sender.address });
  await mine(160);
  await open();
  await waitFor(() => status?.synced && !status.syncing);
  assert(BigInt(status.unlockedBalanceAtomic) > 1000000000000n);
  console.log('Hub scanned private regtest funds through the Core adapter');

  const scenario = process.env.XMR_SWAP_SCENARIO;
  if (scenario) assert(authenticated, 'Swap exercises require XMR_VERIFY_CORE_TRANSPORT=1');
  const swap = scenario ? await (await import('./regtest-swap.mjs')).startSwap({
    scenario, core, hub, classpath, dir, session, buyerReturn: sender.address, sellerReceive: receiver.address,
  }) : undefined;
  const payment = { recipient: swap?.address ?? receiver.address, amountAtomic: '100000000001', maxFeeAtomic: '10000000000' };
  const draft = await command('prepare', payment);
  assert.equal(draft.amountAtomic, payment.amountAtomic);
  assert(!('metadata' in draft || 'privateSpendKey' in draft));
  if (swap) await swap.pinDraft(draft.txId);
  await assert.rejects(command('relay', { id: draft.id }), /relay:pending/);
  await waitFor(() => events.includes('ACCEPTED_REPLY_WITHHELD') && events.includes('LOOKUP_WITHHELD'), 3000);
  assert.equal(events.filter(e => e === 'REQUEST RELAY').length, 1);
  const journal = path.join(dir, 'wallet/pending-payment');
  for (const value of [draft.txId, sender.privateSpendKey])
    assert(!fs.readFileSync(journal).includes(Buffer.from(value)));
  await assert.rejects(command('prepare', payment), /prepare:pending/);
  console.log('Daemon accepted one relay, withheld reply left the wallet pending');

  await worker.terminate();
  const reopened = await open();
  assert.equal(reopened.pending.txId, draft.txId);
  const retry = await command('retry');
  assert.equal(retry.txId, draft.txId);
  assert.equal(retry.id, draft.id);
  await waitFor(() => status?.synced && !status.syncing && status.pending);
  bridge.stdin.write('recover\n');
  await waitFor(() => events.includes('RECOVERED'));
  assert.equal(await command('relay', { id: retry.id }), draft.txId);
  await waitFor(() => events.includes('IDENTICAL_RETRY'), 3000);
  assert.equal(events.filter(e => e === 'REQUEST RELAY').length, 2);
  await mine(12);
  await waitFor(() => status?.synced && !status.syncing && !status.pending);
  assert(!fs.existsSync(journal));
  const outgoing = status.transactions.filter(tx => tx.txId === draft.txId && !tx.incoming);
  assert.equal(outgoing.length, 1);
  assert.equal(outgoing[0].amountAtomic, payment.amountAtomic);
  await worker.terminate();
  worker = undefined;
  const operations = new Set(events.filter(e => e.startsWith('REQUEST ')).map(e => e.slice(8)));
  for (const op of ['INFO', 'BLOCKS', 'OUTPUTS', 'RELAY', 'TRANSACTIONS']) assert(operations.has(op), op);
  const monero = require(sdk);
  if (authenticated) require(path.join(dir, 'monero-core-transport.js')).installCoreTransport(monero, session());
  if (swap) {
    await swap.settle({ monero, endpoint, draft, payment, receiver, sender, bridge, events, waitFor, mine });
  } else {
    const wallet = await monero.createWalletFull({ networkType: monero.MoneroNetworkType.MAINNET,
      regtest: true, privateSpendKey: receiver.privateSpendKey, restoreHeight: 0, proxyToWorker: false });
    try {
      await wallet.setDaemonConnection(endpoint, false);
      await wallet.sync();
      assert.equal(String(await wallet.getBalance()), payment.amountAtomic);
    } finally {
      await wallet.close();
    }
    console.log('Recovered the original payment after worker restart. Exact recipient balance:', payment.amountAtomic);
  }
  await waitFor(() => true);
  console.log('Verified operations:', [...operations].sort().join(', '));
} finally {
  if (worker) await worker.terminate();
  for (const child of children.reverse()) {
    if (!child.pid || child.exitCode !== null || child.signalCode !== null) continue;
    const exit = new Promise(resolve => child.once('exit', resolve));
    child.stdin.end();
    if (child.spawnfile === binary) child.kill('SIGTERM');
    const timer = setTimeout(() => child.kill('SIGKILL'), 10000);
    await exit;
    clearTimeout(timer);
  }
  fs.rmSync(dir, { recursive: true, force: true });
}
