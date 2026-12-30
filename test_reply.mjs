import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { writeSync } from 'node:fs';
import { registerHooks } from 'node:module';
import { Socket } from 'node:net';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const sender = fileURLToPath(new URL('./reply.mjs', import.meta.url));
const senderId = '+12025550100';
const chatId = `any;-;${senderId}`;
const request = { projectId: 'offline', projectSecret: 'dummy-secret', chatId, senderId };
const fixture = JSON.parse(process.env.REPLY_FIXTURE ?? '{}');
const record = (...args) => writeSync(3, JSON.stringify(args) + '\n');

export function createGrpcClient() {
  return {
    messages: {
      async get(guid) {
        record('get', guid);
        return {
          guid, chatGuids: [chatId], isFromMe: false,
          sender: { address: senderId, service: 'iMessage' },
          content: { text: 'question', attachments: [] },
          ...fixture.target,
        };
      },
      async sendText(chat, body, options) {
        record('send', chat, body, options);
        if (fixture.error) throw new Error(request.projectSecret);
        return { guid: 'sent-id', isSent: true, sendErrorCode: 0, ...fixture.sent };
      },
    },
    close() {
      record('close');
      if (fixture.closeError) throw new Error('teardown failed');
    },
  };
}

if (process.argv[1] === sender) {
  Socket.prototype.connect = () => { throw new Error('Network disabled'); };
  globalThis.fetch = async (url, init) => {
    const path = new URL(url).pathname;
    if (init?.method === 'POST' && path === '/projects/offline/imessage/tokens') {
      const numbers = { a: '+12025550101', b: '+12025550102' };
      const auth = fixture.multiple ? { a: 'token-a', b: 'token-b' } : { a: 'token-a' };
      return Response.json({ succeed: true, data: { type: 'dedicated', auth, numbers, expiresIn: 3600 } });
    }
    if (!init?.method && ['/projects/offline/', '/projects/offline/platforms/'].includes(path)) {
      return Response.json({ succeed: true, data: {} });
    }
    record('unexpected request', path);
    throw new Error('Unexpected request');
  };
  registerHooks({
    resolve(specifier, context, next) {
      const resolved = next(specifier, context);
      if (specifier !== '@photon-ai/advanced-imessage/grpc') return resolved;
      const source = `export * from ${JSON.stringify(resolved.url)};
        export { createGrpcClient } from ${JSON.stringify(import.meta.url)};`;
      return { url: `data:text/javascript,${encodeURIComponent(source)}`, shortCircuit: true };
    },
  });
} else {
  function run(input, scenario = {}) {
    const child = spawnSync(process.execPath, ['--import', import.meta.url, sender], {
      input: JSON.stringify({ ...request, messageId: 'initial', text: 'answer', ...input }),
      env: { REPLY_FIXTURE: JSON.stringify(scenario) },
      stdio: ['pipe', 'pipe', 'pipe', 'pipe'], encoding: 'utf8', timeout: 10000,
    });
    assert.ifError(child.error);
    assert.equal(child.signal, null);
    const calls = child.output[3].trim().split('\n').filter(Boolean).map(JSON.parse);
    return { status: child.status, stdout: child.stdout, stderr: child.stderr, calls };
  }

  for (const [messageId, text] of [['original-id', 'first answer'], ['steer-id', 'second answer ☃\n*literal*']]) {
    test(`native reply to ${messageId}`, () => {
      assert.deepEqual(run({ messageId, text }), {
        status: 0, stdout: JSON.stringify({ sentMessageId: 'sent-id' }), stderr: '',
        calls: [['get', messageId], ['send', chatId, text, { replyTo: messageId }], ['close']],
      });
    });
  }

  test('a failed teardown cannot erase a confirmed receipt', () => {
    const result = run({}, { closeError: true });
    assert.deepEqual(JSON.parse(result.stdout), { sentMessageId: 'sent-id' });
    assert.deepEqual(result.calls, attempted);
  });

  const lookup = [['get', 'initial'], ['close']];
  const attempted = [['get', 'initial'], ['send', chatId, 'answer', { replyTo: 'initial' }], ['close']];
  for (const [name, scenario, calls, input] of [
    ['group', {}, [['close']], { chatId: 'any;+;group' }],
    ['ambiguous lines', { multiple: true }, [['close'], ['close']]],
    ['different target', { target: { guid: 'other' } }, lookup],
    ['outbound', { target: { isFromMe: true } }, lookup],
    ['different sender', { target: { sender: { address: 'other', service: 'iMessage' } } }, lookup],
    ...['RCS', 'SMS', 'unknown', undefined].map(service => [
      service ?? 'missing service', { target: { sender: { address: senderId, service } } }, lookup,
    ]),
    ['unconfirmed', { sent: { isSent: false } }, attempted],
    ['send error', { sent: { sendErrorCode: 1 } }, attempted],
    ['missing ID', { sent: { guid: '' } }, attempted],
    ['transport exception', { error: true }, attempted],
  ]) {
    test(`fails closed on ${name}`, () => {
      assert.deepEqual(run(input, scenario), {
        status: 1, stdout: '', stderr: 'Photon reply failed\n', calls,
      });
    });
  }
}
