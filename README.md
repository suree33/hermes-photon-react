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

## Tools

- `photon_react`: Add or remove a Tapback on a specific iMessage.
- `photon_reply`: Reply directly to a specific iMessage.
