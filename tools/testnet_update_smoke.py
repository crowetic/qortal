"""Opt-in extension for the isolated two-node smoke. Only disposable devnet accounts are used."""
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import time
import zipfile

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

ALPHABET = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'


def encode(data):
    result = ''
    n = int.from_bytes(data, 'big')
    while n:
        n, digit = divmod(n, 58)
        result = ALPHABET[digit] + result
    return '1' * (len(data) - len(data.lstrip(b'\0'))) + result


def decode(value):
    n = 0
    for char in value:
        n = n * 58 + ALPHABET.index(char)
    return b'\0' * (len(value) - len(value.lstrip('1'))) + n.to_bytes((n.bit_length() + 7) // 8, 'big')


def sign(admin, reference, payload):
    header = (struct.pack('>IQI', 10, int(time.time() * 1000), 1) + decode(reference)
              + decode(admin['publicKey']) + bytes(28) + struct.pack('>I', 1))
    length = struct.pack('>I', len(payload))
    tail = length + struct.pack('>IQ', 0, 10_000_000)
    signed = header + length + hashlib.sha256(payload).digest() + tail
    signature = Ed25519PrivateKey.from_private_bytes(decode(admin['privateKey'])).sign(signed)
    return encode(header + b'\x01' + length + payload + tail + signature)


def exercise(root, jar, cleanup, apis, keys, processes, common_block):
    from __main__ import HOSTS, ROOT, network, request, require, run, terminate, wait_for
    pid, key = apis[0]
    wait_for('stable bootstrap height', 120, lambda: (common_block() or 0) >= 5)
    request(pid, '/admin/stop', key)
    require(processes[0].wait(timeout=40) == 0, 'Unable to stop bootstrap fixture')
    original = root / 'node-1'
    node = root / 'installed'
    bundle = root / 'bundle.zip'
    with zipfile.ZipFile(bundle, 'w') as archive:
        archive.write(jar, 'qortal.jar')
        archive.write(ROOT / 'tools/qort', 'qort')
        # Reinstall the old seed as a fixed-only client of the other node.
        settings = json.loads((original / 'settings.json').read_text())
        settings.update(fixedNetwork=[HOSTS[1] + ':63392'], testnetAcceptInboundPeers=False)
        archive.writestr('settings.json', json.dumps(settings))
        for name in ('devchain.json', 'rngit/config', 'log4j2.properties'):
            archive.write(original / name, name)
        for suffix in ('data', 'properties', 'script', 'backup', 'lobs'):
            path = original / 'db-devnet' / ('blockchain.' + suffix)
            if path.is_file():
                archive.write(path, 'bootstrap/' + path.name)
    run(ROOT / 'testnet-setup.sh', '--bundle', bundle, '--sha256', hashlib.sha256(bundle.read_bytes()).hexdigest(),
        '--dir', node, '--update-url', 'https://localhost:19443/update')
    updated = root / 'updated.jar'
    with zipfile.ZipFile(jar) as src, zipfile.ZipFile(updated, 'w') as dest:
        for item in src.infolist():
            if item.filename != 'build.properties':
                dest.writestr(item, src.read(item))
        stamp = time.strftime('%Y%m%d%H%M%S', time.gmtime())
        dest.writestr('build.properties', f'build.timestamp={stamp}\nbuild.version=6.1.9-updatefixture\n')
    web = root / 'web'
    web.mkdir()
    payload = bytes.fromhex(run(sys.executable, ROOT / 'tools/testnet-release.py', updated, 'a' * 40, web / 'update'))
    run('openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'key.pem', '-out', 'cert.pem',
        '-days', '1', '-subj', '/CN=localhost', '-addext', 'subjectAltName=DNS:localhost', cwd=root)
    run('keytool', '-importcert', '-noprompt', '-alias', 'fixture', '-file', 'cert.pem', '-keystore', 'test.jks',
        '-storetype', 'JKS', '-storepass', 'changeit', cwd=root)
    serve = """
import http.server, ssl
server = http.server.HTTPServer(('127.0.0.1',19443), http.server.SimpleHTTPRequestHandler)
ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
ctx.load_cert_chain('../cert.pem', '../key.pem')
server.socket = ctx.wrap_socket(server.socket, server_side=True)
server.serve_forever()
"""
    with network(pid), (node / 'run.log').open('wb') as log:
        server = subprocess.Popen([sys.executable, '-c', serve], cwd=web)
        cleanup.callback(terminate, server)
        opts = f'-Djavax.net.ssl.trustStore={root}/test.jks -Xmx512m -XX:ActiveProcessorCount=4 -Duser.home={node}'
        process = subprocess.Popen([node / 'start-testnet.sh'], cwd=node, env=dict(os.environ, JAVA_TOOL_OPTIONS=opts),
                                   stdout=log, stderr=subprocess.STDOUT)
        cleanup.callback(terminate, process)
        processes[0] = process
    try:
        wait_for('fresh install API', 60, lambda: request(pid, '/admin/info'))
        key = request(pid, '/admin/apikey/generate', body='').strip('"')
        apis[0] = (pid, key)
        with network(pid):
            cli_info = json.loads(run(node / 'qort-testnet', 'admin/info', cwd=root))
            require(cli_info.get('isTestNet') is True, 'CLI did not reach local testnet')
            require(run(node / 'qort', 'admin/apikey/test', cwd=root) == 'true', 'Installed CLI authentication failed')
        previous_height = int(request(pid, '/blocks/height'))
        wait_for('bootstrap sync', 100, lambda: (common_block() or 0) > previous_height and all(
            json.loads(request(peer, '/admin/status'))['numberOfConnections'] > 0 for peer, _ in apis))
        admin = keys['minter2']
        reference = request(apis[1][0], '/addresses/lastreference/' + admin['address']).strip('"')
        result = request(apis[1][0], '/transactions/process', apis[1][1], sign(admin, reference, payload))
        require(result == 'true' or json.loads(result).get('type') == 'ARBITRARY', 'Could not import signed update')
        print('Accepted one admin update on isolated testnet', flush=True)
        wait_for('automatic update restart', 230, lambda: 'updatefixture' in request(pid, '/admin/info'))
        require((node / 'qortal.jar').read_bytes() == updated.read_bytes(), 'Updated JAR differs')
        wait_for('post-update sync', 90, common_block)
        print('Verified bootstrap, HTTPS download, native update and restart', flush=True)
    except Exception:
        for path in node.glob('*.log'):
            for line in path.read_text(errors='replace').splitlines()[-300:]:
                if any(word in line.lower() for word in ('auto-update', 'update check', 'exception', 'error', 'failed')):
                    print(line[:180])
        raise
