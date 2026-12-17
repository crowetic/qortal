#!/usr/bin/env python3
"""Smoke test the packaged Core on two disposable Linux nodes (Python 3.12+, iproute2, util-linux)."""
import contextlib
import decimal
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
HOSTS = ('10.91.0.1', '10.91.0.2')


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def run(*args, **kwargs):
    return subprocess.run(args, check=True, text=True, capture_output=True, **kwargs).stdout.strip()


def wait_for(label, seconds, operation):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            result = operation()
            if result:
                return result
        except (ConnectionError, TimeoutError):
            pass
        time.sleep(1)
    raise RuntimeError(f'Timed out waiting for {label}')


@contextlib.contextmanager
def network(pid):
    # Only this single-threaded harness switches namespaces. Never forward keys in command lines.
    with open('/proc/self/ns/net', 'rb') as original, open(f'/proc/{pid}/ns/net', 'rb') as target:
        os.setns(target.fileno(), os.CLONE_NEWNET)
        try:
            yield
        finally:
            os.setns(original.fileno(), os.CLONE_NEWNET)


def request(pid, path, key=None, body=None):
    with network(pid), contextlib.closing(http.client.HTTPConnection('127.0.0.1', 63391, timeout=4)) as conn:
        headers = {'X-API-KEY': key} if key else {}
        if body is not None:
            headers['Content-Type'] = 'text/plain'
        conn.request('GET' if body is None else 'POST', path, body=body, headers=headers)
        response = conn.getresponse()
        if path == '/transactions/process' and response.status != 200:
            raise RuntimeError(f'Update transaction rejected: {response.status} {response.read(256)!r}')
        require(response.status == 200, f'HTTP {response.status} for {path}')
        return response.read().decode().strip()


def check_transport(pid, token, admin_key, enabled):
    def check(route, status, key=None, body=None):
        with network(pid), contextlib.closing(http.client.HTTPConnection('127.0.0.1', 63391, timeout=5)) as conn:
            headers = {'X-Qortal-XMR-Session': 'a' * 32, 'Content-Type': 'application/json'}
            if key:
                headers['X-Qortal-XMR-Key'] = key
            conn.request('GET' if body is None else 'POST', '/crosschain/xmr/v1/' + route, body, headers)
            response = conn.getresponse()
            require(response.status == status, f'Unexpected {response.status} on {route}, expected {status}')
            return json.loads(response.read())

    if enabled:
        check('capabilities', 403)
        check('capabilities', 403, admin_key)
        check('capabilities?key=invalid', 400, token)
        require(check('capabilities', 200, token) == {'version': 1, 'network': 'stagenet', 'relay': True},
                'Wrong wallet capability')
        check('serverinfos', 403)
        servers = check('serverinfos', 200, token)['servers']
        require(len(servers) == 1 and servers[0]['hostName'] == '127.0.0.1', 'Unexpected XMR servers')
        check('json_rpc', 400, token, '{"jsonrpc":"2.0","id":"0","method":"stop_daemon"}')
        check('get_info', 503, token)  # No daemon in the isolated network
    else:
        require(check('capabilities', 404, token)['error'] == 'DISABLED', 'Transport enabled by default')


def terminate(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def isolated_pair(cleanup):
    # Neither node connects to the host or has a default route.
    run('ip', 'link', 'add', 'qdev0', 'type', 'veth', 'peer', 'name', 'qdev1')
    pids = []
    for index, host in enumerate(HOSTS):
        anchor = subprocess.Popen(['unshare', '--net', 'sleep', '600'])
        cleanup.callback(terminate, anchor)
        pid = anchor.pid
        wait_for('network namespace', 6,
                 lambda: os.readlink(f'/proc/{pid}/ns/net') != os.readlink('/proc/self/ns/net'))
        iface = f'qdev{index}'
        run('ip', 'link', 'set', iface, 'netns', str(pid))
        with network(pid):
            run('ip', 'link', 'set', 'lo', 'up')
            run('ip', 'addr', 'add', host + '/30', 'dev', iface)
            run('ip', 'link', 'set', iface, 'up')
            for family in ('-4', '-6'):
                require(not run('ip', family, 'route', 'show', 'default'), 'Unexpected default route')
        pids.append(pid)
    return pids


def smoke(root, cleanup, jar, java):
    pids = isolated_pair(cleanup)
    generated = root / 'generated'
    run(java, '-cp', f'{jar}:{ROOT}/target/test-classes', 'org.qortal.devnet.DevnetGenerator',
        '--out', generated, '--hosts', ','.join(HOSTS), '--start-minutes', '2', '--open-at-deployment', cwd=root)
    key_file = generated / 'devnet-keys.json'
    require(key_file.stat().st_mode & 0o077 == 0, 'Private fixture keys must be owner-only')
    keys = json.loads(key_file.read_text())
    chain = json.loads((generated / 'devchain.json').read_text())
    require(chain['isTestChain'], 'Expected a private chain')
    genesis = chain['genesisInfo']['timestamp'] / 1000
    require(chain['featureTriggers']['atValidateHeight'] == 2**31 - 1, 'Unexpected AT admission policy')
    if os.getenv('QORTAL_TEST_UPDATE') == '1':
        # Leave the initial peer and online-account window intact, then accelerate the fixture.
        chain['blockTimingsByHeight'] = [dict(height=1, target=30000, deviation=15000, power=0.2),
                                         dict(height=2, target=12000, deviation=4000, power=0.2)]
        (generated / 'devchain.json').write_text(json.dumps(chain))
    token = secrets.token_hex(32)
    processes = []
    for i, pid in enumerate(pids, 1):
        node = root / f'node-{i}'
        (node / 'rngit').mkdir(parents=True)
        shutil.copyfile(generated / 'devchain.json', node / 'devchain.json')
        shutil.copyfile(generated / 'rngit-config', node / 'rngit/config')
        shutil.copyfile(ROOT / 'log4j2.properties', node / 'log4j2.properties')
        settings = json.loads((generated / f'settings-node-{i}.json').read_text())
        require(settings['isTestNet'] and not settings['bootstrap'], 'Unexpected network settings')
        settings.update(bindAddress='0.0.0.0', testNtpOffset=0, autoUpdateEnabled=False,
                        testnetApiLoopbackOnly=True, apiRestricted=False, minOutboundPeers=1, allowConnectionsWithOlderPeerVersions=True)
        if i == 1:
            # Seed never dials node 2, so this requires an incoming connection
            # from outside its fixed list. Node 2 remains a fixed-only client.
            settings['fixedNetwork'] = ['192.0.2.1:63392']
            settings['testnetAcceptInboundPeers'] = True
            settings['moneroStagenetDaemonPorts'] = [38081]
            credential = node / 'monero-stagenet.key'
            credential.touch(mode=0o600)
            credential.write_text(token + '\n')
        (node / 'settings.json').write_text(json.dumps(settings))
        with network(pid), (node / 'run.log').open('wb') as log:
            proc = subprocess.Popen([java, '-Xmx512m', '-XX:ActiveProcessorCount=4', f'-Duser.home={node}',
                                     f'-Dlog4j2.configurationFile={node}/log4j2.properties',
                                     '--add-opens=java.base/java.lang=ALL-UNNAMED',
                                     '--add-opens=java.base/java.net=ALL-UNNAMED',
                                     '-jar', jar, 'settings.json'], cwd=node, stdout=log, stderr=subprocess.STDOUT)
        cleanup.callback(terminate, proc)
        processes.append(proc)

    apis = []
    for i, pid in enumerate(pids, 1):
        info = wait_for(f'node {i} API', 45, lambda: json.loads(request(pid, '/admin/info')))
        require(info['isTestNet'] and info['moneroNetwork'] == 'stagenet', 'Unexpected network identity')
        genesis_block = json.loads(request(pid, '/blocks/byheight/1'))
        require(info['testnetGenesisSignature'] == genesis_block['signature'], 'Wrong genesis identity')
        with network(pid):
            listeners = run('ss', '-Hlnt', 'sport = :63391')
            addresses = {line.split()[3] for line in listeners.splitlines()}
            require(bool(addresses) and addresses <= {'127.0.0.1:63391', '[::ffff:127.0.0.1]:63391'},
                    f'Unexpected administration API listeners {addresses}')
        key = request(pid, '/admin/apikey/generate', body='').strip('"')
        require(re.fullmatch(r'[A-Za-z0-9]+', key), 'Missing API key')
        check_transport(pid, token, key, i == 1)
        apis.append((pid, key))
        minted = request(pid, '/admin/mintingaccounts', key, keys[f'minter{i}']['mintingKey'])
        require(minted == 'true', 'Minting key rejected')
        balance = decimal.Decimal(request(pid, '/addresses/balance/' + keys['faucet']['address']))
        require(balance == 1_000_000, 'Wrong genesis balance')

    connections = {}

    def tcp_ready():
        for (pid, key), remote in zip(apis, reversed(HOSTS)):
            peers = json.loads(request(pid, '/peers', key))
            match = next((peer for peer in peers if peer.get('handshakeStatus') == 'COMPLETED'
                          and peer.get('address', '').startswith(remote + ':')
                          and peer.get('direction') == ('INBOUND' if pid == pids[0] else 'OUTBOUND')), None)
            if not match or not match.get('connectionId'):
                return False
            if connections.setdefault(pid, match['connectionId']) != match['connectionId']:
                return False
        return True

    wait_for('TCP handshakes', 35, tcp_ready)
    connected = time.monotonic()
    require(time.time() < genesis, 'Missed the genesis window')
    print('Both nodes ready with the expected faucet balance and TCP peers before genesis', flush=True)

    def common_block():
        height = min(int(request(pid, '/blocks/height')) for pid in pids)
        if height < 2:
            return None
        blocks = [json.loads(request(pid, f'/blocks/byheight/{height}')) for pid in pids]
        if blocks[0]['signature'] and blocks[0]['signature'] == blocks[1]['signature']:
            return height

    height = wait_for('a shared minted block', genesis - time.time() + 120, common_block)
    print(f'Both nodes agree at height {height}', flush=True)

    def mesh():
        for pid, key in apis:
            peers = json.loads(request(pid, '/peers/reticulum', key))
            if not {'BASE', 'DATA'} <= {p['aspect'] for p in peers if p.get('linkStatus') == 'ACTIVE'}:
                return False
        return True

    wait_for('Reticulum BASE and DATA links', 45, mesh)
    if os.getenv('QORTAL_TEST_SEED') == '1':
        # The first direction check can run 210s after startup.
        while time.monotonic() - connected < 235:
            require(tcp_ready(), 'Lost incoming testnet peer during pruning')
            time.sleep(2)
        require(tcp_ready() and common_block(), 'Client diverged after pruning')
    if os.getenv('QORTAL_TEST_UPDATE') == '1':
        from testnet_update_smoke import exercise
        exercise(root, jar, cleanup, apis, keys, processes, common_block)
        wait_for('post-update mesh', 60, mesh)
    for pid, key in apis:
        request(pid, '/admin/stop', key)
    for proc in processes:
        require(proc.wait(timeout=30) == 0, 'Node shutdown failed')
    for log in root.glob('node-*/*.log'):
        require(token.encode() not in log.read_bytes(), 'Transport credential appeared in a node log')
    print('Verified Reticulum BASE and DATA links, credential privacy and clean shutdown')


def main():
    require(hasattr(os, 'setns'), 'Requires Python 3.12+ on Linux')
    java = shutil.which('java')
    require(java, 'Java 21 required')
    jars = list((ROOT / 'target').glob('qortal*.jar'))
    require(len(jars) == 1 and (ROOT / 'target/test-classes/org/qortal/devnet/DevnetGenerator.class').exists(),
            'Build a single JAR and test classes with mvn clean package first')
    # Only modify network interfaces in a new namespace.
    os.unshare(os.CLONE_NEWNET)
    run('ip', 'link', 'set', 'lo', 'up')
    with tempfile.TemporaryDirectory(prefix='qortal-trading-') as temp, contextlib.ExitStack() as cleanup:
        # A concurrent Maven rebuild can replace the JAR during lazy class loading.
        staged = Path(temp) / jars[0].name
        shutil.copyfile(jars[0], staged)
        smoke(Path(temp), cleanup, staged, java)


if __name__ == '__main__':
    if len(sys.argv) == 1:
        os.execvp('unshare', ['unshare', '--user', '--map-root-user', sys.executable, __file__, '--isolated'])
    if sys.argv[1:] != ['--isolated']:
        sys.exit('Usage: python3 tools/test-trading-devnet.py')
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
    main()
