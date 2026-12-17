// Disposable regtest storage. A separate in-memory wrapping key and latest
// receipt per role survive child death in the test supervisor. There is no
// recovery of those keys after loss of the supervisor or rollback of both.
import { createCipheriv, createDecipheriv, createHash, randomBytes } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

export const digest = data => createHash('sha256').update(data).digest('hex');

export function journal(directory, role, id, key) {
  const file = path.join(directory, 'trade');
  const context = Buffer.from(JSON.stringify(['qortal/regtest/journal/v1', role, id]));
  function read(receipt) {
    const blob = fs.readFileSync(file);
    if (digest(blob) !== receipt) throw Error('Unexpected journal revision');
    const decipher = createDecipheriv('aes-256-gcm', key, blob.subarray(0, 12));
    decipher.setAAD(context);
    decipher.setAuthTag(blob.subarray(12, 28));
    return JSON.parse(Buffer.concat([decipher.update(blob.subarray(28)), decipher.final()]));
  }
  function write(state, receipt) {
    if (receipt === undefined) {
      if (fs.existsSync(file)) throw Error('Existing trade');
    } else {
      read(receipt);
    }
    const nonce = randomBytes(12);
    const cipher = createCipheriv('aes-256-gcm', key, nonce);
    cipher.setAAD(context);
    const encrypted = Buffer.concat([cipher.update(JSON.stringify(state)), cipher.final()]);
    const blob = Buffer.concat([nonce, cipher.getAuthTag(), encrypted]);
    const tmp = file + '.' + randomBytes(12).toString('hex') + '.new';
    const fd = fs.openSync(tmp, 'wx', 0o600);
    try {
      fs.writeFileSync(fd, blob);
      fs.fsyncSync(fd);
    } finally {
      fs.closeSync(fd);
    }
    fs.renameSync(tmp, file);
    const dir = fs.openSync(directory, 'r');
    try {
      fs.fsyncSync(dir);
    } finally {
      fs.closeSync(dir);
    }
    return digest(blob);
  }
  return { read, write };
}
