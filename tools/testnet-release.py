#!/usr/bin/env python3
"""Build a Core XOR artifact and the 60 raw bytes for a group 1, service 1 ARBITRARY transaction."""
import argparse
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import re
import struct
import zipfile

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('jar', type=Path)
parser.add_argument('commit', help='40-digit hexadecimal update commit')
parser.add_argument('output', type=Path, help='New file for the XOR download')
args = parser.parse_args()
if not re.fullmatch('[0-9a-f]{40}', args.commit):
    parser.error('Invalid commit')
with zipfile.ZipFile(args.jar) as archive:
    if 'org/qortal/controller/TestnetAutoUpdate.class' not in archive.namelist():
        parser.error('Core lacks testnet update support')
    build = re.search(rb'(?m)^build.timestamp=(\d{14})\s*$', archive.read('build.properties'))
    timestamp = datetime.strptime(build[1].decode(), '%Y%m%d%H%M%S').replace(tzinfo=timezone.utc)
if timestamp > datetime.now(timezone.utc) or args.jar.stat().st_size > 256 << 20:
    parser.error('Future build timestamp or oversized JAR')
table = bytes(n ^ 0x5a for n in range(256))
digest = hashlib.sha256()
with args.jar.open('rb') as source, args.output.open('xb') as destination:
    while chunk := source.read(1 << 20):
        encoded = chunk.translate(table)
        destination.write(encoded)
        digest.update(encoded)
print(struct.pack('>Q20s32s', int(timestamp.timestamp()) * 1000, bytes.fromhex(args.commit), digest.digest()).hex())
