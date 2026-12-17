// The supervisor models two independent local keystores. No secret is passed
// in argv or the environment. This is process separation on one trusted host.
import { fork } from 'node:child_process';
import { once } from 'node:events';
import fs from 'node:fs';
import { randomBytes } from 'node:crypto';
import path from 'node:path';

export function participant({ role, id, buyerReturn, sellerReceive, dir, hub, session }) {
  const cwd = path.join(dir, role);
  fs.mkdirSync(cwd, { mode: 0o700 });
  const key = randomBytes(32).toString('hex');
  let child, receipt, busy = false;

  function request(kind, data) {
    if (busy || !child?.connected) throw Error('Participant unavailable');
    busy = true;
    return new Promise((resolve, reject) => {
      const current = child;
      const timeout = setTimeout(fail, 90000);
      function cleanup() {
        clearTimeout(timeout);
        current.off('message', receive);
        current.off('error', fail);
        current.off('exit', fail);
        busy = false;
      }
      function fail() {
        cleanup();
        current.kill('SIGKILL');
        reject(Error(role + ' refused ' + kind));
      }
      function receive(message) {
        if (message.error || !message.receipt) return fail();
        cleanup();
        receipt = message.receipt;
        resolve(message.value);
      }
      current.once('message', receive);
      current.once('exit', fail);
      current.once('error', fail);
      current.send({ kind, data });
    });
  }

  async function stop() {
    if (child && child.exitCode === null && child.signalCode === null) {
      const exit = once(child, 'exit');
      child.kill('SIGKILL');
      await exit;
    }
  }

  async function start() {
    await stop();
    child = fork(new URL('./regtest-role.mjs', import.meta.url), [hub], {
      cwd, stdio: ['ignore', 'ignore', 'ignore', 'ipc'], execArgv: [], env: { PATH: process.env.PATH },
    });
    return request('open', { key, role, id, receipt, buyerReturn, sellerReceive, profile: session?.() });
  }
  return { start, stop, request };
}
