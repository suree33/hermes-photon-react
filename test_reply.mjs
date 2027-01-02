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
const request = { id: '1', messageId: 'initial', text: 'answer', projectId: 'offline', projectSecret: 'dummy-secret', chatId, senderId };
const fixture = process.argv[1] === sender ? JSON.parse(process.env.REPLY_FIXTURE) : null;
const record = (...args) => writeSync(3, JSON.stringify(args) + '\n');

let grpcUrl;

export function createGrpcClient() {
  record('init');
  let lookups = 0;
  function subscribeEvents() {
    record('subscription');
    throw new Error('Subscriptions disabled');
  }
  return {
    polls: { subscribeEvents },
    groups: { subscribeEvents },
    messages: {
      subscribeEvents,
      async get(guid) {
        record('get', guid);
        lookups++;
        if (lookups === 2 && fixture.missing) {
          const { NotFoundError } = await import(grpcUrl);
          throw new NotFoundError('missing', {});
        }
        return {
          guid, chatGuids: [chatId], isFromMe: false,
          sender: { address: senderId, service: 'iMessage' },
          content: { text: 'question', attachments: [] },
          ...(lookups === 2 ? fixture.secondTarget : fixture.target),
        };
      },
      async sendText(chat, body, options) {
        record('send', chat, body, options);
        if (fixture.signal) process.kill(process.pid, fixture.signal);
        if (fixture.pending) return new Promise(() => {});
        if (fixture.error) throw new Error(request.projectSecret);
        const guid = options.replyTo === 'steer-id' ? 'steer-sent' : 'sent-id';
        return { guid, isSent: true, sendErrorCode: 0, ...fixture.sent };
      },
    },
    close() {
      record('close');
      if (fixture.closeError) throw new Error('teardown failed');
    },
  };
}

if (process.argv[1] === sender) {
  Socket.prototype.connect = () => {
    record('unexpected connection');
    throw new Error('Network disabled');
  };
  globalThis.fetch = async (url, init) => {
    const path = new URL(url).pathname;
    if (init?.method === 'POST' && path === '/projects/offline/imessage/tokens') {
      const credentials = btoa(`${request.projectId}:${request.projectSecret}`);
      if (new Headers(init.headers).get('authorization') !== `Basic ${credentials}`) {
        record('wrong project credentials');
        throw new Error('Unexpected credentials');
      }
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
      grpcUrl = resolved.url;
      const source = `export * from ${JSON.stringify(resolved.url)};
        export { createGrpcClient } from ${JSON.stringify(import.meta.url)};`;
      return { url: `data:text/javascript,${encodeURIComponent(source)}`, shortCircuit: true };
    },
  });
} else {
  function run(input, scenario = {}, more = []) {
    const child = spawnSync(process.execPath, ['--import', import.meta.url, sender], {
      input: [{ ...request, ...input }, ...more].map(row => JSON.stringify(row) + '\n').join(''),
      env: { REPLY_FIXTURE: JSON.stringify(scenario) },
      stdio: ['pipe', 'pipe', 'pipe', 'pipe'], encoding: 'utf8', timeout: 10000, killSignal: 'SIGKILL',
    });
    assert.ifError(child.error);
    assert.equal(child.signal, null);
    const calls = child.output[3].trim().split('\n').filter(Boolean).map(JSON.parse);
    const lines = child.stdout.split('\n');
    assert.equal(lines.pop(), '', 'each receipt must end with a newline');
    return { status: child.status, receipts: lines.map(JSON.parse), stderr: child.stderr, calls };
  }

  const lookup = [['init'], ['get', 'initial'], ['close']];
  const attempted = [['init'], ['get', 'initial'], ['send', chatId, 'answer', { replyTo: 'initial' }], ['close']];
  const receipt = { id: '1', sentMessageId: 'sent-id' };
  const second = { id: '2', chatId, senderId, messageId: 'steer-id', text: 'second answer ☃\n*literal*' };

  test('native replies to original and steer messages share one client without subscriptions', () => {
    assert.deepEqual(run({ messageId: 'original-id', text: 'first answer' }, {}, [second]), {
      status: 0, receipts: [receipt, { id: '2', sentMessageId: 'steer-sent' }], stderr: '',
      calls: [
        ['init'], ['get', 'original-id'], ['send', chatId, 'first answer', { replyTo: 'original-id' }],
        ['get', 'steer-id'], ['send', chatId, second.text, { replyTo: 'steer-id' }], ['close'],
      ],
    });
  });

  test('a distinct follow-up reuses one client and checks the target again', () => {
    assert.deepEqual(run({}, {}, [{ ...second, messageId: 'initial' }]), {
      status: 0, receipts: [receipt, { id: '2', sentMessageId: 'sent-id' }], stderr: '',
      calls: [...attempted.slice(0, -1), ['get', 'initial'], ['send', chatId, second.text, { replyTo: 'initial' }], ['close']],
    });
  });

  for (const [change, scenario] of [
    ['missing', { missing: true }],
    ['different sender', { secondTarget: { sender: { address: 'other', service: 'iMessage' } } }],
    ['different ID', { secondTarget: { guid: 'other' } }],
  ]) {
    test(`follow-up fails closed on a ${change} target despite a warm cache`, () => {
      assert.deepEqual(run({}, scenario, [{ ...second, messageId: 'initial' }]), {
        status: 1, receipts: [receipt], stderr: 'Photon reply failed\n',
        calls: [...attempted.slice(0, -1), ['get', 'initial'], ['close']],
      });
    });
  }

  for (const field of ['projectId', 'projectSecret']) {
    test(`rejects a second ${field} and discards subsequent requests`, () => {
      assert.deepEqual(run({}, {}, [{ ...second, [field]: request[field] }, second]), {
        status: 1, receipts: [receipt], stderr: 'Photon reply failed\n', calls: attempted,
      });
    });
  }

  test('a failed teardown cannot erase a confirmed receipt', () => {
    const result = run({}, { closeError: true });
    assert.deepEqual(result.receipts, [receipt]);
    assert.deepEqual(result.calls, attempted);
  });

  for (const [name, scenario, calls, input] of [
    ['missing credentials', {}, [], { projectSecret: undefined }],
    ['invalid request ID', {}, [], { id: 1 }],
    ['blank reply', {}, [], { text: '   ' }],
    ['blank message ID', {}, [], { messageId: '  ' }],
    ['EOF during send', { pending: true }, attempted],
    ['SIGTERM during send', { pending: true, signal: 'SIGTERM' }, attempted],
    ['SIGINT during send', { pending: true, signal: 'SIGINT' }, attempted],
    ['group', {}, [['init'], ['close']], { chatId: 'any;+;group' }],
    ['ambiguous lines', { multiple: true }, [['init'], ['init'], ['close'], ['close']]],
    ['different target', { target: { guid: 'other' } }, lookup],
    ['outbound', { target: { isFromMe: true } }, lookup],
    ['different sender', { target: { sender: { address: 'other', service: 'iMessage' } } }, lookup],
    ...['RCS', 'SMS', 'unknown', undefined].map(service => [
      service ?? 'missing service', { target: { sender: { address: senderId, service } } }, lookup,
    ]),
    ['unconfirmed', { sent: { isSent: false } }, attempted],
    ['send error', { sent: { sendErrorCode: 1 } }, attempted],
    ['missing ID', { sent: { guid: '' } }, attempted],
    ['newline in receipt ID', { sent: { guid: 'first\nsecond' } }, attempted],
    ['carriage return in receipt ID', { sent: { guid: 'first\rsecond' } }, attempted],
    ['transport exception', { error: true }, attempted],
  ]) {
    test(`fails closed on ${name}`, () => {
      assert.deepEqual(run(input, scenario), {
        status: 1, receipts: [], stderr: 'Photon reply failed\n', calls,
      });
    });
  }
}
