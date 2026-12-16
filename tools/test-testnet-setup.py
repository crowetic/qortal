#!/usr/bin/env python3
"""Offline setup and supervisor fixtures for Linux."""
import hashlib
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

    def test_installs_once(self):
        result = self.install()
        self.assertEqual(0, result.returncode, result.stderr)
        settings = json.loads((self.node / 'settings.json').read_text())
        self.assertTrue(settings['autoUpdateEnabled'] and settings['apiRestricted'])
        self.assertNotEqual(0, self.install().returncode)
        self.assertEqual('database', (self.node / 'db-devnet/blockchain.script').read_text())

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
