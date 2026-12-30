# Photon Messaging for Hermes

This plugin lets Hermes Agent add or remove Tapbacks and reply to individual messages in iMessage DMs.

## Requirements

- Set up [Photon iMessage](https://hermesagent.com/docs/user-guide/messaging/photon) in Hermes Agent.
- For per-message replies, use a Photon project with one iMessage line and set [`allow_silence: true`](https://hermesagent.com/docs/user-guide/messaging#per-platform-and-per-room-intentional-silence) for the DM. This lets Hermes stay silent on any turn in that DM.
- For follow-ups in the same turn, use `/steer` or set [`display.busy_input_mode`](https://hermesagent.com/docs/user-guide/messaging#queue-vs-interrupt-vs-steer-busy-input-mode) to `steer`.

## Install

```sh
hermes plugins install suree33/hermes-photon-tapback
```

When prompted, enable `photon-messaging` and grant `gateway.platform_actions`. Restart the gateway after changing `config.yaml`.
