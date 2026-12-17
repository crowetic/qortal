#!/bin/sh
# Linux testnet installer and foreground supervisor. Run from a downloaded, trusted copy.
set -eu
umask 077
exec python3 - "$0" "$@" <<'PY'
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request
import zipfile

SCRIPT = Path(sys.argv[1]).absolute()
JAR = Path('qortal.jar')
NEXT = Path('testnet-next.jar')
PREVIOUS = Path('.testnet-previous')
SUPPORT = ('log4j2.properties', 'rngit/config')
REQUIRED = {'settings.json', 'devchain.json', *SUPPORT, str(JAR)}
MAX_BUNDLE = 512 << 20
MAX_DB = 64 << 30


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def https(url):
    parsed = urllib.parse.urlsplit(url)
    require(parsed.scheme == 'https' and parsed.hostname and parsed.username is None
            and not parsed.fragment, 'Expected a direct HTTPS URL')
    return url


def share_base(url):
    # Nextcloud's browser download link redirects. Its public DAV endpoint
    # serves the actual file and can also be used by Core's native updater.
    require(not any(c.isspace() for c in url) and '\\' not in url, 'Invalid public folder URL')
    try:
        share = urllib.parse.urlsplit(https(url))
        port = share.port
    except ValueError:
        raise SystemExit('Invalid public folder URL')
    match = re.fullmatch(r'/(?:index\.php/)?s/([A-Za-z0-9_-]+)/?', share.path)
    require(match and not share.query and port != 0, 'Expected a public HTTPS folder URL ending in /s/TOKEN')
    return f'https://{share.netloc}/public.php/dav/files/{match[1]}/'


class DirectOnly(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise SystemExit('Use a direct HTTPS download URL without redirects')


def fetch(source, expected, dest, limit):
    require(re.fullmatch('[a-fA-F0-9]{64}', expected), 'Supply a trusted SHA-256 value')
    stream = (urllib.request.build_opener(DirectOnly).open(https(source), timeout=60)
              if '://' in source else open(source, 'rb'))
    digest = hashlib.sha256()
    with stream, dest.open('xb') as output:
        while block := stream.read(1 << 20):
            require(output.tell() + len(block) <= limit, 'Download too large')
            digest.update(block)
            output.write(block)
    require(digest.hexdigest() == expected.lower(), 'Download checksum mismatch')


def bootstrap_name(name):
    return re.fullmatch(r'bootstrap/(blockchain\.(data|properties|script|backup|lobs)|archive/[0-9]+-[0-9]+\.dat)', name)


def unpack(bundle, node):
    seen = set()
    total = 0
    with zipfile.ZipFile(bundle) as archive:
        for entry in archive.infolist():
            name = entry.filename
            if name in ('bootstrap/', 'bootstrap/archive/', 'rngit/') and entry.is_dir():
                continue
            require(name not in seen and (name in REQUIRED or name == 'qort' or bootstrap_name(name))
                    and not stat.S_ISLNK(entry.external_attr >> 16), 'Unexpected or duplicate bundle entry')
            if name == 'qort':
                require(0 < entry.file_size < 1 << 20, 'Invalid qort helper size')
            seen.add(name)
            total += entry.file_size
            require(total <= MAX_DB + MAX_BUNDLE and (name not in REQUIRED or entry.file_size <= MAX_BUNDLE),
                    'Expanded bundle too large')
            dest = node / name
            dest.parent.mkdir(exist_ok=True, parents=True)
            with archive.open(entry) as source, dest.open('xb') as output:
                shutil.copyfileobj(source, output)
    require(REQUIRED <= seen, 'Missing Core JAR, devchain, public settings, logging or rngit config')


def profile(node):
    settings = json.loads((node / 'settings.json').read_text())
    chain = json.loads((node / 'devchain.json').read_text())
    require(settings.get('isTestNet') is True and chain.get('isTestChain') is True
            and chain.get('genesisInfo', {}).get('transactions')
            and settings.get('blockchainConfig') == 'devchain.json'
            and settings.get('repositoryPath') == 'db-devnet'
            and settings.get('bootstrap') is False and 'userPath' not in settings
            and not settings.get('singleNodeTestnet') and not settings.get('lite')
            and settings.get('moneroNetwork', 'STAGENET').upper() == 'STAGENET',
            'Refusing an unexpected chain or database configuration')
    return settings


def check_seeds(settings):
    peers = settings.get('fixedNetwork')
    require(isinstance(peers, list) and peers and all(
        isinstance(peer, str) and re.fullmatch(r'(?:[a-zA-Z0-9.-]+|\[[a-fA-F0-9:]+\]):[0-9]{1,5}', peer)
        and 0 < int(peer.rsplit(':', 1)[1]) <= 65535 for peer in peers),
        'Genesis sync requires explicit testnet peers with ports')


def java_check():
    version = subprocess.run(['java', '-version'], capture_output=True, text=True, check=True)
    match = re.search(r'version "(\d+)', version.stderr)
    require(match and int(match[1]) >= 21, 'Install Java 21 or newer')


def setup():
    parser = argparse.ArgumentParser(prog='testnet-setup.sh', description='Install a fresh Qortal testnet node')
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--bundle', help='Direct HTTPS URL or local release ZIP')
    source.add_argument('--share', help='Nextcloud HTTPS folder share containing Qortal-Trading-Testnet.zip, '
                        'bootstrap.7z and qortal.update')
    parser.add_argument('--sha256', required=True, help='Release ZIP digest from a trusted developer')
    parser.add_argument('--bootstrap', help='Direct HTTPS URL or local Core bootstrap.7z if omitted from ZIP')
    parser.add_argument('--bootstrap-sha256')
    parser.add_argument('--from-genesis', action='store_true',
                        help='Sync the entire chain from testnet peers without a database snapshot')
    parser.add_argument('--update-url', help='HTTPS XOR JAR URL, optionally containing {commit}')
    parser.add_argument('--public-xmr', action='store_true',
                        help='Enable built-in public HTTPS Monero stagenet servers')
    parser.add_argument('--dir', type=Path, default=Path.home() / 'qortal-testnet')
    args = parser.parse_args(sys.argv[2:])
    if args.share is not None:
        base = share_base(args.share)
        args.bundle = base + 'Qortal-Trading-Testnet.zip'
        args.update_url = args.update_url or base + 'qortal.update'
        if args.bootstrap_sha256 and not args.bootstrap:
            args.bootstrap = base + 'bootstrap.7z'
    require(not args.bootstrap or args.bootstrap_sha256, 'Supply the trusted bootstrap digest')
    require(not args.bootstrap_sha256 or args.bootstrap, 'Specify --bootstrap or --share for the bootstrap digest')
    if args.bootstrap:
        require(re.fullmatch('[a-fA-F0-9]{64}', args.bootstrap_sha256), 'Supply a trusted bootstrap SHA-256 value')
    java_check()
    dest = args.dir.absolute()
    require(not os.path.lexists(dest), 'Choose a new directory. Existing installations are never overwritten.')
    dest.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest.parent) as work:
        work = Path(work)
        node = work / 'node'
        node.mkdir()
        fetch(args.bundle, args.sha256, work / 'bundle.zip', MAX_DB + MAX_BUNDLE)
        unpack(work / 'bundle.zip', node)
        settings = profile(node)
        settings.setdefault('apiPort', 63391)
        settings.setdefault('listenPort', 63392)
        settings.setdefault('listenDataPort', 63394)
        # Old client bundles may omit these lists. Never inherit Core's
        # public gateways when the testnet has not assigned any.
        settings.setdefault('reticulumBackboneGatewayServers', [])
        settings.setdefault('reticulumTcpGatewayServers', [])
        require(type(settings['apiPort']) is int and 1024 <= settings['apiPort'] <= 65535
                and settings['apiPort'] != 12391, 'Use a dedicated testnet API port')
        require(settings.get('localAuthBypassEnabled', False) is False
                and 'apiKey' not in settings and 'apiKeyPath' not in settings,
                'Use a clean testnet profile with local credentials')
        require(not settings.get('moneroStagenetDaemonUrls'), 'Configure custom daemon URLs after installation')
        ports = settings.get('moneroStagenetDaemonPorts', [])
        require(isinstance(ports, list) and len(ports) <= (2 if args.public_xmr else 4),
                'At most four Monero daemons including the two optional public seeds')
        settings['moneroUsePublicStagenetDaemons'] = args.public_xmr
        (node / 'monero-stagenet.key').write_text(secrets.token_hex(32) + '\n')
        if (node / 'qort').exists():
            cli = node / 'qort-testnet'
            (node / 'qort').rename(cli)
            cli.chmod(0o700)
            (node / 'qort').symlink_to(cli.name)
        else:
            print('Older bundle has no qort CLI. Use a current release ZIP for qort-testnet.', file=sys.stderr)
        update = https(args.update_url or settings.get('testnetAutoUpdateUrl', ''))
        settings.update(testnetAutoUpdateUrl=update, autoUpdateEnabled=True, autoRestartEnabled=False,
                        apiRestricted=True, apiWhitelistEnabled=True, apiWhitelist=['127.0.0.1', '::1'],
                        testnetApiLoopbackOnly=True, testnetAcceptInboundPeers=False, uPnPEnabled=False)
        (node / 'settings.json').write_text(json.dumps(settings, indent=2) + '\n')
        with zipfile.ZipFile(node / JAR) as jar:
            require('org/qortal/controller/TestnetAutoUpdate.class' in jar.namelist(), 'Missing testnet updater')
        boot = node / 'bootstrap'
        require(not args.from_genesis or not (boot.exists() or args.bootstrap),
                'Choose either a bootstrap or --from-genesis')
        require(args.from_genesis or boot.exists() or args.bootstrap,
                'Bundle lacks a bootstrap. Supply --bootstrap-sha256 with --share or use --from-genesis.')
        if args.bootstrap:
            require(not boot.exists() and args.bootstrap_sha256, 'Supply one bootstrap and its trusted digest')
            archive = work / 'bootstrap.7z'
            fetch(args.bootstrap, args.bootstrap_sha256, archive, MAX_DB)
            # Only extract named DB files from the pinned native archive, never node keys or settings.
            boot.mkdir()
            listing = subprocess.check_output(['7z', 'l', '-slt', '-ba', str(archive)], text=True,
                                              env=dict(os.environ, LC_ALL='C'))
            size = 0
            for item in listing.strip().split('\n\n'):
                fields = dict(line.split(' = ', 1) for line in item.splitlines() if ' = ' in line)
                original = fields.get('Path', '')
                name = original.removeprefix('./')
                directory = fields.get('Folder') == '+' or fields.get('Attributes', '').startswith('D')
                if name in ('bootstrap', 'bootstrap/archive') and directory:
                    continue
                require(bootstrap_name(name) and not directory
                        and 'Symbolic Link' not in fields and 'Hard Link' not in fields
                        and not re.search(r'(^| )l[rwx-]{9}', fields.get('Attributes', '')), 'Unexpected bootstrap entry')
                size += int(fields['Size'])
                require(size <= MAX_DB, 'Expanded database too large')
                path = node / name
                path.parent.mkdir(exist_ok=True)
                with path.open('xb') as output:
                    subprocess.run(['7z', 'x', '-so', str(archive), original], stdout=output, check=True)
                    require(output.tell() == int(fields['Size']), 'Bootstrap size mismatch')
        if args.from_genesis:
            check_seeds(settings)
            (node / '.sync-from-genesis').touch(mode=0o600)
        else:
            for name in ('blockchain.script', 'blockchain.properties'):
                require((boot / name).is_file() and (boot / name).stat().st_size, 'Missing bootstrap database')
            boot.rename(node / 'db-devnet')
        start = node / 'start-testnet.sh'
        shutil.copyfile(SCRIPT, start)
        start.chmod(0o700)
        node.rename(dest)
    print('Start with', dest / 'start-testnet.sh')


def restore():
    # Hard links keep the previous release available without copying the JAR.
    with tempfile.TemporaryDirectory(dir='.') as tmp:
        for name in (*SUPPORT, str(JAR)):
            old = PREVIOUS / name
            if old.exists():
                link = Path(tmp) / old.name
                os.link(old, link)
                link.replace(name)
    (PREVIOUS / 'applying').unlink(missing_ok=True)


def activate():
    with tempfile.TemporaryDirectory(dir='.') as tmp:
        stage = Path(tmp)
        changed = {}
        with zipfile.ZipFile(NEXT) as archive:
            for name in SUPPORT:
                entry = 'testnet/' + name
                if entry in archive.namelist():
                    if archive.getinfo(entry).file_size >= 1 << 20:
                        raise ValueError('Oversized support file')
                    path = stage / Path(name).name
                    path.write_bytes(archive.read(entry))
                    changed[name] = path
        changed[str(JAR)] = NEXT
        backup = stage / 'previous'
        backup.mkdir()
        for name in changed:
            old = backup / name
            old.parent.mkdir(exist_ok=True)
            os.link(name, old)
        (backup / 'applying').touch()
        if PREVIOUS.exists():
            PREVIOUS.rename(stage / 'older')
        backup.rename(PREVIOUS)
        for name, path in changed.items():
            path.replace(name)
        (PREVIOUS / 'applying').unlink()


def start():
    java_check()
    os.chdir(SCRIPT.parent)
    lock = open('.testnet.lock', 'a')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if (PREVIOUS / 'applying').exists():
        restore()
    settings = profile(Path('.'))
    marker = Path('.sync-from-genesis')
    if Path('db-devnet/blockchain.properties').is_file():
        marker.unlink(missing_ok=True)
    else:
        check_seeds(settings)
        require(marker.is_file() and not os.path.lexists('db-devnet'), 'Missing or incomplete testnet database')
    command = ['java', '-Dqortal.testnetLauncher=true', '-Djava.awt.headless=true',
               '-Dlog4j2.configurationFile=log4j2.properties', '--add-opens=java.base/java.lang=ALL-UNNAMED',
               '--add-opens=java.base/java.net=ALL-UNNAMED', '-jar', str(JAR), 'settings.json']
    while True:
        NEXT.unlink(missing_ok=True)
        child = subprocess.Popen(command, pass_fds=(lock.fileno(),))
        def forward(signum, frame):
            child.send_signal(signum)
        signal.signal(signal.SIGTERM, forward)
        signal.signal(signal.SIGINT, forward)
        code = child.wait()
        if code != 42:
            sys.exit(code)
        require(NEXT.is_file() and not NEXT.is_symlink(), 'Missing verified update')
        # Only the Core updater requests exit 42 after it verifies the signed on-chain digest.
        try:
            activate()
        except (OSError, ValueError, zipfile.BadZipFile, RuntimeError):
            if (PREVIOUS / 'applying').exists():
                restore()
            print('Update activation failed. Restarting existing Core without updates.', file=sys.stderr)
            command[1] = '-Dqortal.testnetLauncher=false'


if SCRIPT.name == 'start-testnet.sh':
    start()
else:
    setup()
PY
