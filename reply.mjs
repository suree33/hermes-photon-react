import { writeSync } from 'node:fs';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';
import { createInterface } from 'node:readline';

const require = createRequire(resolve(process.cwd(), 'package.json'));
let app;
let provider;
let stopping = false;

function outboundProvider() {
  const { definePlatform } = require('spectrum-ts');
  const { imessage } = require('spectrum-ts/providers/imessage');
  const definition = imessage.config().__definition;
  return definePlatform(definition.name, {
    ...definition,
    actions: {
      ...definition.actions,
      getMessage(context, space, id) {
        // Spectrum 12 keys its message cache by client and returns cached targets on NotFound.
        // Give each lookup its own cache key without replacing the authenticated gRPC connection.
        const client = context.client.map(line => ({ ...line, client: Object.create(line.client) }));
        return definition.actions.getMessage({ ...context, client }, space, id);
      },
    },
  });
}

async function reply(request) {
  const { id, projectId, projectSecret, chatId, senderId, messageId, text: body } = request;
  const fields = [id, chatId, senderId, messageId, body];
  if (!app) fields.push(projectId, projectSecret);
  else if ('projectId' in request || 'projectSecret' in request) throw new Error();
  if (!fields.every(value => typeof value === 'string' && value.trim())) throw new Error();

  const { Spectrum, text } = require('spectrum-ts');
  if (!app) {
    provider = outboundProvider();
    app = await Spectrum({
      projectId, projectSecret, providers: [provider.config()], options: { logLevel: 'silent' },
    });
  }
  const space = await provider(app).space.get(chatId);
  if (stopping || space.id !== chatId || space.type !== 'dm') throw new Error();

  // Spectrum binds fetched messages to the requested space. Hermes must
  // authorize the chat/message pair from the inbound event before each request.
  const target = await space.getMessage(messageId);
  if (stopping || target?.id !== messageId || target.direction !== 'inbound' ||
      target.space.id !== chatId || target.space.type !== 'dm' ||
      target.sender?.id !== senderId || target.sender.service !== 'iMessage') {
    throw new Error();
  }

  const sent = await target.reply(text(body));
  if (stopping || sent?.direction !== 'outbound' || sent.isSent !== true || sent.sendErrorCode !== 0 ||
      typeof sent.id !== 'string' || !sent.id.trim() || /[\r\n]/.test(sent.id)) {
    throw new Error();
  }
  writeSync(1, JSON.stringify({ id, sentMessageId: sent.id }) + '\n');
}

function fail() {
  writeSync(2, 'Photon reply failed\n');
  process.exit(1);
}

async function stop(failed) {
  if (stopping) return;
  stopping = true;
  setTimeout(fail, 1000);
  try {
    await app?.stop();
  } catch {
    fail();
  }
  if (failed) fail();
  process.exit(0);
}

process.on('SIGTERM', () => stop(true));
process.on('SIGINT', () => stop(true));
process.stdin.once('end', () => setTimeout(() => stop(true), 1000));
try {
  for await (const line of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
    if (stopping) break;
    await reply(JSON.parse(line));
  }
  await stop(false);
} catch {
  await stop(true);
}
