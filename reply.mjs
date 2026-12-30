import { readFileSync, writeSync } from 'node:fs';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';

async function reply({ projectId, projectSecret, chatId, senderId, messageId, text: body }) {
  const fields = [projectId, projectSecret, chatId, senderId, messageId, body];
  if (!fields.every(value => typeof value === 'string' && value.trim())) throw new Error();

  const require = createRequire(resolve(process.cwd(), 'package.json'));
  const { Spectrum, text } = require('spectrum-ts');
  const { imessage } = require('spectrum-ts/providers/imessage');
  const app = await Spectrum({
    projectId, projectSecret, providers: [imessage.config()], options: { logLevel: 'silent' },
  });
  try {
    const space = await imessage(app).space.get(chatId);
    if (space.id !== chatId || space.type !== 'dm') throw new Error();

    // Spectrum binds fetched messages to the requested space. Hermes must
    // authorize the chat/message pair from the inbound event before launch.
    const target = await space.getMessage(messageId);
    if (target?.id !== messageId || target.direction !== 'inbound' ||
        target.space.id !== chatId || target.space.type !== 'dm' ||
        target.sender?.id !== senderId || target.sender.service !== 'iMessage') {
      throw new Error();
    }

    const sent = await target.reply(text(body));
    if (sent?.direction !== 'outbound' || sent.isSent !== true || sent.sendErrorCode !== 0 ||
        typeof sent.id !== 'string' || !sent.id.trim() || /[\r\n]/.test(sent.id)) {
      throw new Error();
    }
    writeSync(1, JSON.stringify({ sentMessageId: sent.id }));
  } finally {
    await app.stop();
  }
}

try {
  await reply(JSON.parse(readFileSync(0, 'utf8')));
} catch {
  process.stderr.write('Photon reply failed\n');
  process.exitCode = 1;
}
