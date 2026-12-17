#!/usr/bin/env python3
"""Offline setup and supervisor fixtures for Linux."""
import hashlib
import http.server
import threading
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import zipfile

SETUP = Path(__file__).resolve().parents[1] / 'testnet-setup.sh'


class SetupTests(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.root = Path(workspace.name)
        self.node = self.root / 'node'
        self.bundle = self.root / 'files.zip'
        self.files = {
            'settings.json': json.dumps(dict(isTestNet=True, blockchainConfig='devchain.json',
                                             repositoryPath='db-devnet', bootstrap=False)),
            'devchain.json': json.dumps(dict(isTestChain=True, genesisInfo=dict(transactions=[{}]))),
            'qort': (SETUP.parent / 'tools/qort').read_bytes(),
            'rngit/config': 'config', 'log4j2.properties': 'logging',
            'bootstrap/blockchain.properties': 'props', 'bootstrap/blockchain.script': 'database',
        }
        jar = io.BytesIO()
        with zipfile.ZipFile(jar, 'w') as archive:
            archive.writestr('org/qortal/controller/TestnetAutoUpdate.class', b'fixture')
        self.files['qortal.jar'] = jar.getvalue()

    def install(self, *args, digest=None, url='https://cloud.qortal.org/s/example/download'):
        with zipfile.ZipFile(self.bundle, 'w') as archive:
            for name, body in self.files.items():
                archive.writestr(name, body)
        return subprocess.run([SETUP, '--dir', self.node, '--bundle', self.bundle, '--update-url', url,
                               '--sha256', digest or hashlib.sha256(self.bundle.read_bytes()).hexdigest(),
                               *args], capture_output=True, text=True)

    def test_genesis_requires_explicit_choice_and_no_snapshot(self):
        self.assertNotEqual(0, self.install('--from-genesis').returncode)
        del self.files['bootstrap/blockchain.script'], self.files['bootstrap/blockchain.properties']
        self.assertNotEqual(0, self.install().returncode)
        self.assertNotEqual(0, self.install('--from-genesis', '--bootstrap', self.bundle,
                                           '--bootstrap-sha256', 'a' * 64).returncode)
        self.assertNotEqual(0, self.install('--from-genesis').returncode)
        profile = json.loads(self.files['settings.json'])
        for seeds in ([], [''], ['example.org:99999'], ['example.org']):
            self.files['settings.json'] = json.dumps(dict(profile, fixedNetwork=seeds))
            self.assertNotEqual(0, self.install('--from-genesis').returncode)
        self.files['settings.json'] = json.dumps(dict(profile, fixedNetwork=['192.0.2.1:63392']))
        result = self.install('--from-genesis')
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertTrue((self.node / '.sync-from-genesis').is_file())
        self.assertFalse((self.node / 'db-devnet').exists())
        settings = json.loads((self.node / 'settings.json').read_text())
        self.assertTrue(settings['testnetApiLoopbackOnly'])
        self.assertFalse(settings['testnetAcceptInboundPeers'])

    def test_installs_once(self):
        result = self.install()
        self.assertEqual(0, result.returncode, result.stderr)
        settings = json.loads((self.node / 'settings.json').read_text())
        self.assertTrue(settings['autoUpdateEnabled'] and settings['apiRestricted'])
        self.assertNotEqual(0, self.install().returncode)
        self.assertEqual('database', (self.node / 'db-devnet/blockchain.script').read_text())

    def share_install(self, share, *args):
        with zipfile.ZipFile(self.bundle, 'w') as archive:
            for name, body in self.files.items():
                archive.writestr(name, body)
        # Intercept only the downloader in the child. No network or TLS exception.
        (self.root / 'sitecustomize.py').write_text("""import urllib.request
from pathlib import Path
def fixture(self, url, **kwargs):
    root = Path(__file__).parent
    base = 'https://cloud.example:8443/public.php/dav/files/a-B_c/'
    return (root / {base+'Qortal-Trading-Testnet.zip': 'files.zip', base+'bootstrap.7z': 'bootstrap.7z'}[url]).open('rb')
urllib.request.OpenerDirector.open = fixture
""")
        return subprocess.run([SETUP, '--dir', self.node, '--share', share, '--sha256',
                               hashlib.sha256(self.bundle.read_bytes()).hexdigest(), *args],
                              env=dict(os.environ, PYTHONPATH=str(self.root)), capture_output=True, text=True)

    def test_share_embedded_bootstrap_and_update_override(self):
        url = 'https://cloud.example:8443/index.php/s/a-B_c/'
        result = self.share_install(url, '--update-url', 'https://releases.example/{commit}')
        self.assertEqual(0, result.returncode, result.stderr)
        settings = json.loads((self.node / 'settings.json').read_text())
        self.assertEqual('https://releases.example/{commit}', settings['testnetAutoUpdateUrl'])

    @unittest.skipUnless(shutil.which('7z'), '7z required')
    def test_share_external_bootstrap_requires_independent_pin(self):
        (self.root / 'bootstrap').mkdir()
        for name in list(self.files):
            if name.startswith('bootstrap/'):
                (self.root / name).write_text(self.files.pop(name))
        subprocess.run(['7z', 'a', '-bso0', 'bootstrap.7z', 'bootstrap'], cwd=self.root, check=True)
        digest = hashlib.sha256((self.root / 'bootstrap.7z').read_bytes()).hexdigest()
        share = 'https://cloud.example:8443/s/a-B_c'
        self.assertIn('--bootstrap-sha256', self.share_install(share).stderr)
        self.assertIn('checksum mismatch', self.share_install(share, '--bootstrap-sha256', '0'*64).stderr)
        self.assertFalse(self.node.exists())
        result = self.share_install(share, '--bootstrap-sha256', digest)
        self.assertEqual(0, result.returncode, result.stderr)
        settings = json.loads((self.node / 'settings.json').read_text())
        self.assertEqual('https://cloud.example:8443/public.php/dav/files/a-B_c/qortal.update',
                         settings['testnetAutoUpdateUrl'])
        self.assertEqual('database', (self.node / 'db-devnet/blockchain.script').read_text())

    def test_invalid_share_does_not_download(self):
        for url in ('http://cloud.example/s/test', 'https://user@cloud.example/s/test',
                    'https://cloud.example/s/../', 'https://cloud.example/s/test/download',
                    'https://cloud.example/s/test?path=/other', 'https://cloud.example/s/t%2Fother',
                    'https://cloud.example:bad/s/test'):
            result = self.share_install(url)
            self.assertNotEqual(0, result.returncode)
            self.assertNotIn('Traceback', result.stderr)
            self.assertFalse(self.node.exists())

    def test_default_ports_and_independent_xmr_credentials(self):
        result = self.install()
        self.assertEqual(0, result.returncode, result.stderr)
        settings = json.loads((self.node / 'settings.json').read_text())
        self.assertEqual(63391, settings['apiPort'])
        self.assertEqual(63392, settings['listenPort'])
        self.assertEqual(63394, settings['listenDataPort'])
        self.assertEqual([], settings['reticulumBackboneGatewayServers'])
        self.assertEqual([], settings['reticulumTcpGatewayServers'])
        self.assertFalse(settings.get('moneroUsePublicStagenetDaemons', False))
        first = self.node / 'monero-stagenet.key'
        self.assertRegex(first.read_text().strip(), r'^[0-9a-f]{64}$')
        self.assertEqual(0o600, first.stat().st_mode & 0o777)
        self.node = self.root / 'second'
        result = self.install('--public-xmr')
        self.assertEqual(0, result.returncode, result.stderr)
        settings = json.loads((self.node / 'settings.json').read_text())
        self.assertTrue(settings['moneroUsePublicStagenetDaemons'])
        self.assertNotEqual(first.read_bytes(), (self.node / 'monero-stagenet.key').read_bytes())

    def test_xmr_public_seeds_require_opt_in_and_two_available_slots(self):
        settings = json.loads(self.files['settings.json'])
        settings.update(moneroStagenetDaemonPorts=[38081, 38082, 38083], moneroUsePublicStagenetDaemons=True)
        self.files['settings.json'] = json.dumps(settings)
        self.assertNotEqual(0, self.install('--public-xmr').returncode)
        self.assertEqual(0, self.install().returncode)
        self.assertFalse(json.loads((self.node / 'settings.json').read_text())['moneroUsePublicStagenetDaemons'])

    def test_cli_uses_installed_port_and_key_from_another_directory(self):
        received = []

        class Endpoint(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                received.append((self.path, self.headers.get('X-API-KEY'), self.rfile.read(int(self.headers['Content-Length']))))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'true')

            def log_message(self, *args):
                pass

        with http.server.HTTPServer(('127.0.0.1', 0), Endpoint) as server:
            settings = json.loads(self.files['settings.json'])
            settings['apiPort'] = server.server_port
            self.files['settings.json'] = json.dumps(settings)
            result = self.install()
            self.assertEqual(0, result.returncode, result.stderr)
            (self.node / 'apikey.txt').write_text('testnetOnly')
            (self.root / 'apikey.txt').write_text('wrongKey')
            env = dict(os.environ, HOME=str(self.root))
            for variable in ('BASE_URL', 'QORTAL_TESTNET_DIR'):
                env.pop(variable, None)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                alias = self.root / 'qort'
                alias.symlink_to(self.node / 'qort')
                for cli in (self.node / 'qort', self.node / 'qort-testnet', alias):
                    result = subprocess.run([cli, 'POST', 'example', '@-'], input=b'body', capture_output=True,
                                            timeout=5, cwd=self.root, env=env)
                    self.assertEqual(0, result.returncode, result.stderr)
                    self.assertEqual(('/example', 'testnetOnly', b'body'), received[-1])
                for arg in ('http://127.0.0.1:12391/admin/status', '//example.org'):
                    self.assertNotEqual(0, subprocess.run([cli, arg], env=env, capture_output=True).returncode)
                port = settings.pop('apiPort')
                (self.node / 'settings.json').write_text(json.dumps(settings))
                self.assertNotEqual(0, subprocess.run([cli, 'admin/status'], env=env, capture_output=True).returncode)
                settings.update(isTestNet=False, apiPort=port)
                (self.node / 'settings.json').write_text(json.dumps(settings))
                self.assertNotEqual(0, subprocess.run([cli, 'admin/status'], env=env, capture_output=True).returncode)
                self.assertEqual(3, len(received))
            finally:
                server.shutdown()
                thread.join()

    def test_bad_inputs_leave_no_node(self):
        self.assertNotEqual(0, self.install(digest='0'*64).returncode)
        self.assertNotEqual(0, self.install(url='http://example.org').returncode)
        for name in ['../oops', 'devnet-keys.json', 'bootstrap/../../oops', 'apikey.txt']:
            self.files[name] = 'bad'
            self.assertNotEqual(0, self.install().returncode)
            del self.files[name]
        self.files['devchain.json'] = '{"isTestChain":false}'
        self.assertNotEqual(0, self.install().returncode)
        self.assertFalse(self.node.exists())

    def test_supervised_release_is_applied_as_a_set(self):
        with tempfile.TemporaryDirectory() as tools:
            # Simulate the verified-update exit once, then an ordinary node stop.
            java = Path(tools) / 'java'
            java.write_text("""#!/bin/sh
set -eu
if [ "$1" = "-version" ]; then echo 'openjdk version "21"' >&2; exit 0; fi
if [ -f candidate.jar ]; then mv candidate.jar testnet-next.jar; exit 42; fi
exit 0
""")
            java.chmod(0o700)
            for valid in (False, True):
                self.node = self.root / str(valid)
                result = self.install()
                self.assertEqual(0, result.returncode, result.stderr)
                update = self.node / 'candidate.jar'
                with zipfile.ZipFile(update, 'w') as jar:
                    jar.writestr('testnet/log4j2.properties', 'newlog')
                    jar.writestr('testnet/rngit/config', 'newconfig' if valid else 'x' * (1 << 20))
                    jar.writestr('testnet/settings.json', 'never install this')
                expected = update.read_bytes() if valid else self.files['qortal.jar']
                settings = (self.node / 'settings.json').read_bytes()
                subprocess.run([self.node / 'start-testnet.sh'], check=True, capture_output=True, timeout=10,
                               env=dict(os.environ, PATH=tools + ':' + os.environ['PATH']))
                self.assertEqual(expected, (self.node / 'qortal.jar').read_bytes())
                self.assertEqual(settings, (self.node / 'settings.json').read_bytes())
                self.assertEqual('newlog' if valid else 'logging', (self.node / 'log4j2.properties').read_text())
                self.assertEqual('newconfig' if valid else 'config', (self.node / 'rngit/config').read_text())

    @unittest.skipUnless(shutil.which('7z'), '7z required')
    def test_external_bootstrap(self):
        boot = self.root / 'bootstrap'
        boot.mkdir()
        for filename in list(self.files):
            if filename.startswith('bootstrap/'):
                (self.root / filename).write_text(self.files.pop(filename))
        archive = self.root / 'bootstrap.7z'
        subprocess.run(['7z', 'a', '-bso0', archive, 'bootstrap'], cwd=self.root, check=True)
        result = self.install('--bootstrap', archive, '--bootstrap-sha256', hashlib.sha256(archive.read_bytes()).hexdigest())
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual('database', (self.node / 'db-devnet/blockchain.script').read_text())


if __name__ == '__main__':
    unittest.main()
