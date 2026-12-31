# Photon Messaging for Hermes

This plugin lets Hermes Agent add or remove Tapbacks and reply to individual messages in iMessage DMs.

## Requirements

- Set up [Photon iMessage](https://hermesagent.com/docs/user-guide/messaging/photon) in Hermes Agent.
- For per-message replies, use a Photon project with one iMessage line. For turns started by a user, set [`allow_silence: true`](https://hermesagent.com/docs/user-guide/messaging#per-platform-and-per-room-intentional-silence) for the DM. This lets Hermes stay silent on any turn in that DM.

## Install

```sh
hermes plugins install suree33/hermes-photon-tapback
```

When prompted, enable `photon-messaging` and grant `gateway.platform_actions`. Restart the gateway after changing `config.yaml`.

## Target a message

Use `target="initial"` for the message that started the turn. For a later message, use the exact `message_id` from its Gateway origin. The plugin accepts a later message only after Hermes has delivered it to the agent as a steer in the same DM turn.

If a background notification started the turn, use the exact `message_id` of a steered DM for either tool. The notification is never a target, so `initial` and an omitted target do not work. Hermes already permits silence on internal turns.

- `photon_react` takes either `emoji` or `remove=true`. Omit `target` to react to the opener.
- `photon_reply` takes `target` and `text`. You can send a distinct follow-up to the same message. The plugin blocks a second attempt with the same text and target in this turn, even if the first send is still in progress or delivery is uncertain.
