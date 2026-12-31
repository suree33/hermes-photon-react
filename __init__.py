import asyncio
import json
import re
import weakref
from contextlib import suppress
from contextvars import Context
from hashlib import sha256
from pathlib import Path
from secrets import token_hex
from threading import Lock
from unicodedata import category

from wcwidth import wcwidth
from wcwidth.grapheme import _is_extended_pictographic, iter_graphemes

DM_GUIDANCE = (
    "Photon DMs: Fulfill pending requests. Prefer photon_react alone when acknowledgment suffices. "
    "Prefer photon_reply when asked for a native reply or to answer distinct topics on their respective messages. "
    "Otherwise use normal text for one topic, even across messages."
)

DESCRIPTION = (
    "Set or remove your Tapback in this Photon DM. Pass either emoji or remove=true. "
    "On failure or uncertain delivery, reply in text. "
    "On success with nothing left to address, return only [SILENT]."
)


def _is_single_emoji(value: object) -> bool:
    if not isinstance(value, str) or next(iter_graphemes(value), None) != value:
        return False
    # Regional flags, keycaps and subdivision flags use distinct sequences.
    if re.fullmatch(r"[🇦-🇿]{2}|[0-9#*]\ufe0f?\u20e3|🏴[\U000e0061-\U000e007a]+\U000e007f", value):
        return True
    for part in value.split("\u200d"):
        if not part or not _is_extended_pictographic(ord(part[0])):
            return False
        # Extended_Pictographic reserves unassigned slots. wcwidth knows newer emoji than Python.
        if category(part[0]) == "Cn" and wcwidth(part[0]) != 2:
            return False
        if not re.fullmatch(r"\ufe0f?[🏻-🏿]?", part[1:]):
            return False
    return True


async def _live_dm(plugin_id, action) -> dict:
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
    profile = get_active_profile_name()
    if (not key or event is None or is_delegated_child_context()
            or session.bound_session_env("HERMES_CRON_SESSION")
            or session.bound_session_env("HERMES_SESSION_PLATFORM") != "photon"
            or session.bound_session_env("HERMES_SESSION_CHAT_TYPE") != "dm"
            or session.bound_session_env("HERMES_SESSION_PROFILE") not in ("", profile)
            or not (isinstance(chat_id, str) and chat_id.strip())
            or (not event.internal and not (isinstance(message_id, str) and message_id.strip()))):
        return {"error": "no_current_photon_dm"}
    if not plugin_capability_granted(plugin_id, "gateway.platform_actions"):
        return {"error": "gateway.platform_actions not granted"}

    platform = Platform("photon")
    runner, adapter = _live_adapter(platform, chat_id)
    if adapter is None or not getattr(runner, "_gateway_loop", None):
        return {"error": "photon_unavailable"}

    async def dispatch():
        # A worker may retain a copied context after the session has moved on.
        state = runner._peek_session_state(key)
        if state is None or state.turn.running_event() is not event:
            return {"error": "turn_expired"}
        source = event.source
        if (source.platform != platform or source.chat_type != "dm" or source.chat_id != chat_id
                or source.profile not in (None, "", profile) or source.profile_route_rejected or event.user_id == ""
                or event.reply_anchor_override):
            return {"error": "ambiguous_photon_target"}
        if not event.internal and (
                not isinstance(event.message_id, str) or not event.message_id.strip()
                or event.message_id != source.message_id
                or (state.turn.follow_up_event is not event and message_id != event.message_id)):
            return {"error": "ambiguous_photon_target"}
        if not adapter.is_connected or adapter.platform != platform:
            return {"error": "photon_unavailable"}
        return await action(runner, adapter, event, state.turn)

    return await _dispatch_on_gateway_loop(runner, dispatch, "Photon gateway unavailable")


REPLY_DESCRIPTION = (
    "Send a native reply in this Photon DM turn. "
    "Use target='initial' for a user opener or the exact message_id from a steered message's Gateway origin. "
    "Never retry or repeat an attempted answer, even if delivery is uncertain. Follow the result's next instruction."
)


def _identity(event, ingress_ref=None):
    from hermes_cli.profiles import get_active_profile_name

    source = event.source
    transport = source._transport_adapter_ref
    if event.internal and transport is None:
        transport = ingress_ref
    if (event.reply_anchor_override or source.is_bot or source.profile_route_rejected
            or source.platform.value != "photon" or source.chat_type != "dm"
            or source.detached_route or source.shared_session or source.thread_id
            or not transport or transport() is None
            or not all(isinstance(v, str) and v.strip() for v in (source.chat_id, source.user_id))
            or event.sender_id() != source.user_id):
        return None
    if not event.internal and (not isinstance(event.message_id, str) or not event.message_id.strip()
                               or event.message_id == "initial" or event.message_id != source.message_id):
        return None
    return (source.profile or get_active_profile_name(), source.chat_id, source.user_id,
            source.user_id_alt, source.scope_id, source.parent_chat_id, transport)


class _Replies:
    def __init__(self, key, turn, identity, opener):
        self.key = key
        self.turn = weakref.ref(turn)
        self.turn_id = turn.agent._current_turn_id
        self.identity = identity
        self.transport = identity[-1]
        self.invalidated = False
        self.pending = {}
        self.targets = {} if opener.internal else {"initial": opener.message_id}
        self.attempted = set()
        self.delivered = set()


def _current_turn(replies, event, key):
    turn = replies.turn()
    return (not replies.invalidated and turn is not None and turn.running_event() is event and key == replies.key
            and replies.turn_id == getattr(turn.agent, "_current_turn_id", None)
            and _identity(event, replies.transport) == replies.identity
            and (None if event.internal else event.message_id) == replies.targets.get("initial"))


_REPLY_TIMEOUT = 20
_REPLY_IDLE = 300


class _ReplyWorker:
    def __init__(self, adapter):
        self.loop = asyncio.get_running_loop()
        self.lock = asyncio.Lock()
        self.process = self.idle = self.config = None
        self.shutdown = weakref.finalize(adapter, self.schedule_stop)

    def schedule_stop(self):
        if not self.loop.is_closed():
            self.loop.call_soon_threadsafe(self.stop, context=Context())

    def stop(self, *, abort=False):
        if self.idle:
            self.idle.cancel()
            self.idle = None
        process, self.process = self.process, None
        self.config = None
        if process is None:
            return
        process.stdin.close()
        if abort:
            self.kill(process)
        else:
            self.loop.call_later(3, self.kill, process, context=Context())

    @staticmethod
    def kill(process):
        if process.returncode is None:
            with suppress(ProcessLookupError):
                process.kill()

    async def exchange(self, payload):
        process = self.process
        process.stdin.write(json.dumps(payload).encode() + b"\n")
        await process.stdin.drain()
        line = await process.stdout.readline()
        result = json.loads(line)
        receipt = result["sentMessageId"]
        if (not line.endswith(b"\n") or result["id"] != payload["id"] or not isinstance(receipt, str)
                or not receipt.strip() or "\n" in receipt or "\r" in receipt):
            raise ValueError("Invalid Photon receipt")
        return receipt

    async def reply(self, adapter, chat_id, sender_id, message_id, text, current) -> str:
        from plugins.platforms.photon.adapter import _record_sent_text_async
        from plugins.platforms.photon.sidecar_paths import _sidecar_dir

        config = (adapter._node_bin, _sidecar_dir(), adapter._project_id, adapter._project_secret)
        node, sidecar, project, secret = config
        payload = {"id": token_hex(16), "chatId": chat_id, "senderId": sender_id, "messageId": message_id, "text": text}
        async with self.lock, asyncio.timeout(_REPLY_TIMEOUT):
            try:
                if self.process is None or self.process.returncode is not None or self.config != config:
                    self.stop()
                    if not (sidecar / "node_modules" / "spectrum-ts").is_dir():
                        raise RuntimeError("Photon SDK not installed")
                    spawn = asyncio.create_subprocess_exec(
                        node, str(Path(__file__).resolve().with_name("reply.mjs")), cwd=sidecar, env={},
                        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
                    )
                    self.process = await self.loop.create_task(spawn, context=Context())
                    self.config = config
                    payload.update(projectId=project, projectSecret=secret)
                elif self.idle:
                    self.idle.cancel()
                if not current() or (adapter._project_id, adapter._project_secret) != (project, secret):
                    raise RuntimeError("Photon target expired")
                receipt = await self.exchange(payload)
            except BaseException:
                self.stop(abort=True)
                raise
            self.idle = self.loop.call_later(_REPLY_IDLE, self.stop, context=Context())
        adapter._record_sent_message(receipt)
        await _record_sent_text_async(chat_id, receipt, text)
        return receipt


class _ReplyTargets:
    def __init__(self, manager):
        self.turns, self.unmatched_drains, self.lock = vars(manager).setdefault(
            "_photon_messaging_turns_v1", ({}, weakref.WeakValueDictionary(), Lock())
        )

    def replies_for(self, opener, turn, key, identity):
        replies = self.turns.get(id(opener))
        if replies is None and len(self.turns) < 128 and id(opener) not in self.unmatched_drains:
            replies = self.turns[id(opener)] = _Replies(key, turn, identity, opener)
            weakref.finalize(opener, self.turns.pop, id(opener), None)
        return replies

    def pre_gateway_dispatch(self, event, gateway, **kwargs):
        from gateway.platforms.event import MessageType

        identity = _identity(event)
        if event.internal or not identity or event.message_type != MessageType.TEXT or event.media_urls or event.media_types:
            return
        command = event.get_command()
        if command not in (None, "steer"):
            return
        key = gateway._session_key_for_source(event.source)
        state = gateway._peek_session_state(key)
        opener = state.turn.running_event() if state else None
        if (not opener or not getattr(state.turn.agent, "_current_turn_id", None)
                or _identity(opener, event.source._transport_adapter_ref) != identity
                or event.message_id == opener.message_id):
            return
        text = (event.get_command_args() if command == "steer" else event.text).strip()
        if not text:
            return
        envelope = gateway._steer_text_with_origin(text, event)
        lines = envelope.split("\n", 2)
        if len(lines) != 3 or json.loads(lines[1]).get("message_id") != event.message_id:
            return
        with self.lock:
            replies = self.replies_for(opener, state.turn, key, identity)
            if replies is not None and replies.identity == identity and len(replies.pending) + len(replies.targets) < 64:
                replies.pending[sha256(envelope.encode()).digest()] = event.message_id

    def on_steer_drained(self, session_id, turn_id, platform, text, **kwargs):
        from agent.delegation_context import is_delegated_child_context
        from gateway import session_context as session

        event = session._SESSION_TURN_EVENT.get()
        if platform != "photon" or event is None or is_delegated_child_context():
            return
        with self.lock:
            replies = self.turns.get(id(event))
            if replies is None:
                self.unmatched_drains[id(event)] = event
                return
            if not _current_turn(replies, event, session.bound_session_key()):
                return
            agent = replies.turn().agent
            if not session_id or not turn_id or session_id != agent.session_id or turn_id != agent._current_turn_id:
                return
            drained, parts = getattr(agent, "_steer_last_drain", (None, None))
            if drained != text or not parts:
                return
            ids = [replies.pending.pop(sha256(part.text.encode()).digest(), None) for part in parts]
            if not all(ids) or len(set(ids)) != len(ids):
                replies.invalidated = True
                return
            replies.targets.update((mid, mid) for mid in ids)

    def verified_target(self, adapter, event, turn, target):
        from gateway import session_context as session

        key = session.bound_session_key()
        if (not getattr(turn.agent, "_current_turn_id", None)
                or session.bound_session_env("HERMES_SESSION_ACTOR_ID") != event.sender_id()):
            return None
        if target == "initial":
            identity = _identity(event)
            if event.internal or not identity or event.source._transport_adapter_ref() is not adapter:
                return None
            replies = self.replies_for(event, turn, key, identity)
        else:
            replies = self.turns.get(id(event))
        if (not replies or replies.turn() is not turn or not _current_turn(replies, event, key)
                or replies.transport() is not adapter or target not in replies.targets):
            return None
        return replies, replies.targets[target]

    def reply_target(self, adapter, event, turn, target):
        match = self.verified_target(adapter, event, turn, target)
        if match and target == "initial" and len(match[0].targets) == 1 and match[0].pending:
            return None
        return match


def register(ctx):
    from gateway import session_context as session

    ctx.register_system_prompt_section(
        "photon-messaging.dm", lambda info: DM_GUIDANCE if info.get("platform") == "photon" else ""
    )

    targets = _ReplyTargets(getattr(ctx, "_manager", ctx))
    workers = weakref.WeakKeyDictionary()
    unloaded = False

    def shutdown():
        nonlocal unloaded
        with targets.lock:
            unloaded = True
            for worker in list(workers.values()):
                worker.shutdown()

    ctx.on_unload(shutdown)

    ctx.register_hook("pre_gateway_dispatch", targets.pre_gateway_dispatch)
    ctx.register_hook("on_steer_drained", targets.on_steer_drained)

    async def photon_reply(args):
        async def send(runner, adapter, event, turn):
            with targets.lock:
                if unloaded:
                    return {"error": "photon_unavailable"}
                match = targets.reply_target(adapter, event, turn, target)
                if match is None:
                    return {"error": "no_matching_photon_target"}
                replies, mid = match
                if not event.internal and runner._room_allow_silence(event.source) is not True:
                    return {"error": "allow_silence_required"}
                attempt = (mid, sha256(text.encode()).digest())
                if attempt in replies.attempted:
                    return {"error": "reply_already_attempted"}
                replies.attempted.add(attempt)
                worker = workers.get(adapter)
                if worker is None:
                    worker = workers[adapter] = _ReplyWorker(adapter)

            def current():
                from gateway.outbound.senders import _live_adapter
                from hermes_cli.plugin_capabilities import plugin_capability_granted

                if not plugin_capability_granted(ctx.plugin_id, "gateway.platform_actions"):
                    return False
                owner, live = _live_adapter(adapter.platform, event.source.chat_id)
                state = runner._peek_session_state(replies.key)
                if owner is not runner or live is not adapter or not adapter.is_connected or not state or state.turn is not turn:
                    return False
                with targets.lock:
                    return (not unloaded and targets.reply_target(adapter, event, turn, target) == match
                            and (event.internal or runner._room_allow_silence(event.source) is True))

            sent = await worker.reply(adapter, event.source.chat_id, event.sender_id(), mid, text, current)
            if not isinstance(sent, str) or not sent.strip():
                return {"error": "reply_unconfirmed"}
            with targets.lock:
                replies.delivered.add(attempt)
                answered = {message_id for message_id, _ in replies.delivered}
                if replies.attempted != replies.delivered:
                    guidance = "Check all results. Report uncertain delivery without repeating it. Answer only unattempted topics."
                elif (answered == set(replies.targets.values()) and _current_turn(replies, event, session.bound_session_key())
                      and (event.internal or runner._room_allow_silence(event.source) is True)):
                    guidance = "Handle any new messages first. If nothing is unanswered, return only [SILENT]."
                else:
                    guidance = "Answer only unattempted topics."
            return {"success": True, "next": guidance}

        if (not isinstance(args, dict) or args.keys() != {"text", "target"}
                or not all(isinstance(v, str) and v.strip() for v in args.values())):
            result = {"error": "invalid_reply_arguments"}
        else:
            target, text = args["target"], args["text"]
            try:
                result = await _live_dm(ctx.plugin_id, send)
            except Exception:
                result = {"error": "reply_unconfirmed"}
        if "error" in result:
            result["next"] = ("Report the issue in text. Never retry or repeat an attempted answer, "
                              "even if delivery is uncertain. Answer unattempted topics normally.")
        return json.dumps(result)

    ctx.register_tool(
        name="photon_reply", toolset="photon_reply", handler=photon_reply,
        is_async=True, strict_args=True, default_platforms=("photon",), description=REPLY_DESCRIPTION,
        schema={
            "name": "photon_reply", "description": REPLY_DESCRIPTION,
            "parameters": {
                "type": "object", "required": ["text", "target"], "additionalProperties": False,
                "properties": {key: {"type": "string", "minLength": 1} for key in ("text", "target")},
            },
        },
    )

    async def photon_react(args):
        if not isinstance(args, dict):
            return json.dumps({"error": "invalid_reaction_arguments"})
        target = args.get("target")
        if "target" in args and (not isinstance(target, str) or not target.strip()):
            return json.dumps({"error": "invalid_reaction_arguments"})
        action = args.keys() - {"target"}
        if action == {"emoji"} and _is_single_emoji(args["emoji"]):
            emoji = args["emoji"]
        elif action == {"remove"} and args["remove"] is True:
            emoji = None
        else:
            return json.dumps({"error": "Pass one emoji in emoji or set remove=true."})

        async def react(_runner, adapter, event, turn):
            mid = event.message_id
            with targets.lock:
                if unloaded:
                    return {"error": "photon_unavailable"}
                if event.internal or target is not None:
                    match = targets.verified_target(adapter, event, turn, target)
                    if match is None:
                        return {"error": "no_matching_photon_target"}
                    _, mid = match
            chat_id = event.source.chat_id
            if emoji is None:
                result = await adapter.remove_reaction(chat_id=chat_id, message_id=mid)
            else:
                result = await adapter.add_reaction(chat_id=chat_id, message_id=mid, emoji=emoji)
            if isinstance(result, dict) and result.get("success") is True:
                return {"success": True}
            return {"error": "tapback_failed"}

        try:
            return json.dumps(await _live_dm(ctx.plugin_id, react))
        except Exception:
            return json.dumps({"error": "tapback_failed"})

    ctx.register_tool(
        name="photon_react", toolset="photon_react", handler=photon_react,
        is_async=True, strict_args=True, default_platforms=("photon",),
        description=DESCRIPTION,
        schema={
            "name": "photon_react", "description": DESCRIPTION,
            "parameters": {
                "type": "object", "minProperties": 1, "maxProperties": 2, "additionalProperties": False,
                "properties": {
                    "target": {
                        "type": "string", "minLength": 1,
                        "description": (
                            "Omit for a user opener or use 'initial'. "
                            "For a steered message, use the exact message_id from its Gateway origin."
                        ),
                    },
                    "emoji": {
                        "type": "string", "minLength": 1,
                        "description": "One emoji. ❤️ 👍 👎 😂 ‼️ ❓ become native Tapbacks. Others are custom reactions.",
                    },
                    "remove": {"type": "boolean", "enum": [True], "description": "Retract your Tapback."},
                },
            },
        },
    )