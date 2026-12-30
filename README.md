# Photon Messaging for Hermes

`photon_react` sets or retracts a Tapback. `photon_reply` lets the agent answer distinct questions in one turn as separate native iMessage replies. A single question still gets a normal answer.

## Install or migrate

Configure [Hermes Photon](https://hermesagent.com/docs/user-guide/messaging/photon) first. Use a Photon Cloud project with one iMessage line. The plugin uses the running adapter's Node executable, project credentials and installed Spectrum SDK. It does not start another listener.

```sh
hermes plugins remove photon-tapback  # only when migrating from the old plugin ID
hermes plugins install suree33/hermes-photon-tapback
hermes plugins capabilities photon-messaging
```

Enable `photon-messaging` and approve `gateway.platform_actions` when prompted. The repository name stays the same. Do not update the old installation in place or leave both installed. If you explicitly select toolsets, keep `photon_react` and add `photon_reply`. For subsequent updates use `hermes plugins update photon-messaging`.

In the serving profile's `config.yaml`, merge the [messaging settings](https://hermesagent.com/docs/user-guide/messaging/) below, then restart the gateway. Replace the placeholder with the exact Photon chat ID. The silence permission affects **all** healthy turns in that DM, not just these tools. Without it the reply tool refuses to send.

```yaml
display:
  busy_input_mode: steer  # profile-wide; omit if using explicit /steer instead
platforms:
  photon:
    channel_overrides:
      "<Photon DM chat ID>":
        allow_silence: true
```

## Behavior and limits

- Use `target: initial` for the opening message and the exact steered `message_id` for each follow-up. Send one answer per topic. Follow the tool result: return only `[SILENT]` when all replies succeed and no later question needs an answer, never repeat attempted answers, and report uncertain delivery instead of retrying.
- Only the active non-delegated DM turn can reply. The plugin matches gateway [ingress and steer-drain hooks](https://hermesagent.com/docs/user-guide/features/hooks) against the same sender, adapter and turn. Quoted IDs, queued or merged messages without separate origins, redacted origins and unsupported drains are not reply targets. Use ordinary text instead. This requires the standard Hermes session authority. Legacy busy callbacks that bypass ingress do not qualify.
- Hermes 1.1.2's [plugin actions](https://hermesagent.com/docs/user-guide/features/plugins) have no reply verb, and its Photon adapter ignores `reply_to`. A short-lived Node process uses [Spectrum's native reply](https://photon.codes/docs/spectrum-ts/reactions-and-replies) with the [iMessage provider](https://photon.codes/docs/spectrum-ts/providers/imessage). SMS, RCS and ambiguous lines are unsupported. The plugin relies on Hermes turn and adapter internals; retest on upgrade.
- The plugin attempts each target once per live turn, even after a timeout. A send receipt does not guarantee delivery to the device. The ledger is in memory and does not cover process restarts or separate turns. The agent, not a final-output filter, decides whether to call the tool and follow its guidance.

## Offline checks

Run `python -m unittest -v` in the Hermes environment and `hermes plugins doctor --ci .` from this repository. From the Hermes Photon sidecar directory with dependencies installed, run `node --test /absolute/path/to/test_reply.mjs`. The SDK tests replace the Cloud and gRPC transports and block network connections.
