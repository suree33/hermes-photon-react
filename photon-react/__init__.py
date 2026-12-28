import json

TAPBACKS = ("❤️", "👍", "👎", "😂", "‼️", "❓")
DESCRIPTION = (
    "React to the current Photon DM on the default profile. "
    "If the Tapback succeeds and no further reply is needed, respond only with [SILENT]. "
    "If it fails or the user needs an answer, reply in text."
)


async def _send(emoji: str, plugin_id: str) -> dict:
    from agent.delegation_context import is_delegated_child_context
    from gateway import session_context as session
    from gateway.config import Platform
    from gateway.outbound.send import _dispatch_on_gateway_loop
    from gateway.outbound.senders import _live_adapter
    from hermes_cli.plugin_capabilities import plugin_capability_granted
    from hermes_cli.profiles import get_active_profile_name

    event = session._SESSION_TURN_EVENT.get()
    key = session.bound_session_key()
    chat_id = session.bound_session_env("HERMES_SESSION_CHAT_ID")
    message_id = session.bound_session_env("HERMES_SESSION_MESSAGE_ID")
    if (not key or event is None or event.internal or is_delegated_child_context()
            or session.bound_session_env("HERMES_CRON_SESSION")
            or session.bound_session_env("HERMES_SESSION_PLATFORM") != "photon"
            or session.bound_session_env("HERMES_SESSION_CHAT_TYPE") != "dm"
            or session.bound_session_env("HERMES_SESSION_PROFILE") not in ("", "default")
            or get_active_profile_name() != "default"
            or not all(isinstance(v, str) and v.strip() for v in (chat_id, message_id))):
        return {"error": "no_current_photon_dm"}
    if not plugin_capability_granted(plugin_id, "gateway.platform_actions"):
        return {"error": "gateway.platform_actions not granted"}

    platform = Platform("photon")
    runner, adapter = _live_adapter(platform, chat_id)
    if adapter is None or not getattr(runner, "_gateway_loop", None):
        return {"error": "photon_unavailable"}

    async def react():
        # A worker may retain a copied context after the session has moved on.
        state = runner._peek_session_state(key)
        if state is None or state.turn.running_event() is not event:
            return {"error": "turn_expired"}
        source = event.source
        if (source.platform != platform or source.chat_type != "dm" or source.chat_id != chat_id
                or source.profile not in (None, "", "default")
                or not isinstance(event.message_id, str) or not event.message_id.strip()
                or event.message_id != source.message_id or event.reply_anchor_override
                or (state.turn.follow_up_event is not event and message_id != event.message_id)):
            return {"error": "ambiguous_photon_target"}
        if not adapter.is_connected or adapter.platform != platform:
            return {"error": "photon_unavailable"}
        # Queued follow-ups bind a new event but inherit the opener's MESSAGE_ID.
        result = await adapter.add_reaction(chat_id=chat_id, message_id=event.message_id, emoji=emoji)
        if isinstance(result, dict) and result.get("success") is True:
            return {"success": True}
        return {"error": "tapback_failed"}

    return await _dispatch_on_gateway_loop(runner, react, "photon_react: gateway unavailable")


def register(ctx):
    async def photon_react(args):
        if not isinstance(args, dict) or args.keys() != {"emoji"} or args["emoji"] not in TAPBACKS:
            return json.dumps({"error": "expected a native Tapback emoji only"})
        try:
            return json.dumps(await _send(args["emoji"], ctx.plugin_id))
        except Exception:
            return json.dumps({"error": "tapback_failed"})

    ctx.register_tool(
        name="photon_react", toolset="photon_react", handler=photon_react,
        is_async=True, strict_args=True, default_platforms=("photon",),
        description=DESCRIPTION,
        schema={
            "name": "photon_react", "description": DESCRIPTION,
            "parameters": {
                "type": "object", "required": ["emoji"], "additionalProperties": False,
                "properties": {"emoji": {"type": "string", "enum": list(TAPBACKS)}},
            },
        },
    )
