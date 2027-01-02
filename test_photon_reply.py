import asyncio
import contextlib
import contextvars
import gc
import json
import shutil
import tempfile
import weakref
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, Mock, call, patch

from agent.delegation_context import delegated_child_context
from agent.interrupt_control import InterruptControlMixin, notify_steer_drained
from gateway import session_context
from gateway.config import PlatformConfig
from gateway.platforms.base import BasePlatformAdapter
from gateway.platforms.event import MessageEvent
from gateway.run import GatewayRunner
from gateway.session import SessionSource
from plugins.platforms.photon.adapter import PhotonAdapter

from test_photon_react import PhotonFixture


class PhotonReplyTest(PhotonFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.assertIn('photon_reply', self.tools)
        self.invoke = self.tools['photon_reply']['handler']
        self.adapter = Mock(**vars(self.adapter))
        self.transport = patch.object(self.plugin._ReplyWorker, 'reply', return_value='sent')
        self.reply = self.transport.start()
        self.addCleanup(self.transport.stop)
        self.source.user_id = 'sender'
        self.source._transport_adapter_ref = weakref.ref(self.adapter)
        self.bind(user_id='sender')
        self.agent = self.turn.agent = InterruptControlMixin()
        self.agent.platform, self.agent.session_id, self.agent._current_turn_id = 'photon', 'session', 'turn'
        self.runner = object.__new__(GatewayRunner)
        self.runner._gateway_loop = self.loop
        self.runner._room_allow_silence = lambda source: True
        self.runner._session_key_for_source = lambda source: 'session-A'
        self.runner._session_state('session-A').turn = self.turn
        self.runner.config = SimpleNamespace()
        self.runner._profile_scope_for_source = lambda source: contextlib.nullcontext()
        self.runner._effective_busy_input_mode = lambda source: 'steer'
        self.runner._delivery_adapter_for = lambda source: self.adapter
        self.runner._clarify_takeover = lambda *args: False
        self.runner._draining = False
        self.runner._busy_interrupt_and_ack = AsyncMock()
        self.live.return_value = (self.runner, self.adapter)
        self.enterContext(patch('gateway.run._load_gateway_config', return_value={}))
        self.enterContext(patch('gateway.session._should_redact_pii', return_value=False))
        self.enterContext(patch('hermes_cli.plugins._delivery_manager', return_value=self.manager))

    def reload_plugin(self):
        self.unload()
        self.register_plugin()
        self.invoke = self.tools['photon_reply']['handler']
        self.enterContext(patch.object(self.plugin._ReplyWorker, 'reply', self.reply))

    def inbound(self, mid='msg-B', text='next', **route):
        source = SessionSource(self.source.platform, route.pop('chat_id', 'chat-A'), message_id=mid,
                               user_id=route.pop('user_id', 'sender'), **route)
        source._transport_adapter_ref = self.source._transport_adapter_ref
        event = MessageEvent(text=text, source=source, message_id=mid)
        contextvars.Context().run(self.hooks['pre_gateway_dispatch'], event=event, gateway=self.runner)
        return self.runner._steer_text_with_origin(text.strip(), event)

    async def drain(self, *parts):
        for part in parts:
            self.agent.steer(part)
        await asyncio.to_thread(notify_steer_drained, self.agent, self.agent._drain_pending_steer(), 'after_tools')

    async def send(self, target, text='answer'):
        return json.loads(await self.invoke({'text': text, 'target': target}))

    async def assert_tapback_refused(self, target):
        for action in ({'emoji': '👍'}, {'remove': True}):
            result = json.loads(await self.tool['handler']({'target': target, **action}))
            self.assertEqual(set(result), {'error'})
            self.assertTrue(result['error'])
        self.react.assert_not_called()
        self.unreact.assert_not_called()

    async def test_malformed_target_never_falls_back_to_opener(self):
        for target in (None, False, 1, [], {}, '', '  ', ' initial', 'initial ', 'override'):
            with self.subTest(target=target):
                await self.assert_tapback_refused(target)
        for args in ({'emoji': '👍'}, {'remove': True}):
            result = await self.tool['handler']({'target': 'initial', **args})
            self.assertEqual(json.loads(result), {'success': True})
        self.react.assert_awaited_once_with(chat_id='chat-A', message_id='msg-A', emoji='👍')
        self.unreact.assert_awaited_once_with(chat_id='chat-A', message_id='msg-A')

    async def test_tapbacks_follow_drained_ids_without_requiring_silence(self):
        self.runner._room_allow_silence = lambda source: False
        await self.drain(self.inbound(), self.inbound('msg-C'))
        await self.drain(self.inbound('msg-D'))
        for args, mid in (({'target': 'msg-C'}, 'msg-C'), ({'target': 'msg-B'}, 'msg-B'),
                          ({'target': 'initial'}, 'msg-A'), ({}, 'msg-A')):
            with self.subTest(args=args):
                for action in ({'emoji': '👍'}, {'remove': True}):
                    self.assertEqual(json.loads(await self.tool['handler']({**args, **action})), {'success': True})
                self.react.assert_awaited_once_with(chat_id='chat-A', message_id=mid, emoji='👍')
                self.unreact.assert_awaited_once_with(chat_id='chat-A', message_id=mid)
                self.react.reset_mock()
                self.unreact.reset_mock()
        self.reply.assert_not_called()

    async def test_tapback_neither_answers_nor_reserves_a_reply(self):
        pending = self.inbound()
        await self.assert_tapback_refused('msg-B')
        for args in ({}, {'target': 'initial'}):
            result = await self.tool['handler']({'emoji': '👍', **args})
            self.assertEqual(json.loads(result), {'success': True})
            self.react.assert_awaited_once_with(chat_id='chat-A', message_id='msg-A', emoji='👍')
            self.react.reset_mock()
        await self.drain(pending)
        self.assertEqual(json.loads(await self.tool['handler']({'target': 'msg-B', 'emoji': '👍'})), {'success': True})
        self.react.assert_awaited_once_with(chat_id='chat-A', message_id='msg-B', emoji='👍')
        first = await self.send('initial')
        self.assertTrue(first['success'])
        self.assertNotIn('[SILENT]', first['next'])
        self.assertIn('[SILENT]', (await self.send('msg-B'))['next'])
        self.assertEqual(self.reply.await_args_list, [
            call(self.adapter, 'chat-A', 'sender', 'msg-A', 'answer', ANY),
            call(self.adapter, 'chat-A', 'sender', 'msg-B', 'answer', ANY),
        ])

    async def test_initial_can_answer_a_single_dm_without_repeating_text(self):
        for target in ('msg-A', 'other'):
            self.assertEqual((await self.send(target))['error'], 'no_matching_photon_target')
        result = await asyncio.to_thread(lambda: asyncio.run(self.send('initial')))
        self.assertTrue(result.get('success'), result)
        self.assertIn('[SILENT]', result['next'])
        self.assertEqual((await self.send('initial'))['error'], 'reply_already_attempted')
        self.reply.assert_awaited_once_with(self.adapter, 'chat-A', 'sender', 'msg-A', 'answer', ANY)

    async def test_distinct_replies_to_one_message_leave_the_other_unanswered(self):
        await self.drain(self.inbound())
        for text in ('answer', 'follow-up'):
            result = await self.send('msg-B', text)
            self.assertTrue(result['success'])
            self.assertNotIn('[SILENT]', result['next'])
        self.assertEqual((await self.send('msg-B'))['error'], 'reply_already_attempted')
        self.assertIn('[SILENT]', (await self.send('initial'))['next'])
        self.assertEqual(self.reply.await_args_list, [
            call(self.adapter, 'chat-A', 'sender', 'msg-B', 'answer', ANY),
            call(self.adapter, 'chat-A', 'sender', 'msg-B', 'follow-up', ANY),
            call(self.adapter, 'chat-A', 'sender', 'msg-A', 'answer', ANY),
        ])

    async def test_single_dm_requires_the_live_actor_adapter_and_turn(self):
        for obj, field, value in ((self.source, 'is_bot', True), (self.source, 'shared_session', True),
                                  (self.source, 'thread_id', 'other'), (self.source, 'profile', 'other'),
                                  (self.source, '_transport_adapter_ref', lambda: object()),
                                  (self.agent, '_current_turn_id', None), (self.turn, 'event', None)):
            with self.subTest(field=field), patch.object(obj, field, value):
                self.assertIn('error', await self.send('initial'))
        self.bind(user_id='other')
        self.assertIn('error', await self.send('initial'))
        self.reply.assert_not_called()
        self.bind(user_id='sender')
        self.assertTrue((await self.send('initial')).get('success'))

    async def test_unmatched_first_drain_blocks_the_opener_even_after_reload(self):
        await self.drain('unverified')
        self.assertEqual((await self.send('initial'))['error'], 'no_matching_photon_target')
        self.reload_plugin()
        self.assertEqual((await self.send('initial'))['error'], 'no_matching_photon_target')
        self.reply.assert_not_called()

    async def dispatch_busy_dm(self):
        runner, key = self.runner, 'session-A'
        adapter = self.adapter = object.__new__(PhotonAdapter)
        BasePlatformAdapter.__init__(adapter, PlatformConfig(), self.source.platform)
        adapter._running = True
        adapter._last_inbound_by_chat = {}
        self.live.return_value = runner, adapter
        if not self.event.internal:
            self.source._transport_adapter_ref = weakref.ref(adapter)
        runner.session_authority = SimpleNamespace(sessions={})
        runner._hm_estop_gate = lambda *args: None
        runner._hm_pre_turn_intercepts = AsyncMock(return_value=(False, None))
        runner._route_plaintext_approval_while_busy = AsyncMock(return_value=False)
        runner._authorization_home_for_source = lambda source: None
        runner._is_user_authorized_for_source = lambda source: True
        runner._admit_bot_message_for_source = lambda source: True
        runner._admit_bot_chain = lambda event: True
        adapter._message_handler = runner._handle_message
        adapter._active_sessions[key] = asyncio.Event()
        adapter._session_tasks[key] = asyncio.current_task()
        adapter._event_session_key = lambda event: key
        adapter._busy_session_handler = AsyncMock(side_effect=AssertionError('legacy callback bypassed ingress'))
        adapter.send = AsyncMock(side_effect=AssertionError('real send attempted'))
        adapter.add_reaction = self.react
        adapter.remove_reaction = self.unreact
        await adapter._dispatch_inbound({
            'space': {'type': 'dm', 'id': 'chat-A'}, 'sender': {'id': 'sender'},
            'messageId': 'msg-B', 'content': {'type': 'text', 'text': '  next  '},
        })
        adapter._busy_session_handler.assert_not_called()
        adapter.send.assert_not_called()
        runner._busy_interrupt_and_ack.assert_awaited_once()

    async def test_notification_allows_only_the_drained_dm(self):
        self.event.internal = True
        self.event.message_id = self.source.message_id = None
        self.source._transport_adapter_ref = None
        self.bind(user_id='sender', message_id='')
        self.runner._room_allow_silence = lambda source: False
        await self.dispatch_busy_dm()
        await self.assert_tapback_refused('msg-B')
        self.assertIn('error', await self.send('msg-B'))
        await self.drain()
        for target in ('initial', 'msg-A'):
            await self.assert_tapback_refused(target)
            self.assertIn('error', await self.send(target))
        for args in ({'emoji': '👍'}, {'remove': True}):
            self.assertIn('error', json.loads(await self.tool['handler'](args)))
        self.react.assert_not_called()
        self.unreact.assert_not_called()
        self.reply.assert_not_called()
        for args in ({'emoji': '👍'}, {'remove': True}):
            self.assertEqual(json.loads(await self.tool['handler']({'target': 'msg-B', **args})), {'success': True})
        self.react.assert_awaited_once_with(chat_id='chat-A', message_id='msg-B', emoji='👍')
        self.unreact.assert_awaited_once_with(chat_id='chat-A', message_id='msg-B')
        self.assertIn('[SILENT]', (await self.send('msg-B'))['next'])
        self.assertEqual((await self.send('msg-B'))['error'], 'reply_already_attempted')
        self.reply.assert_awaited_once_with(self.adapter, 'chat-A', 'sender', 'msg-B', 'answer', ANY)

    async def test_notification_keeps_the_ingress_adapter_and_actor(self):
        self.event.internal = True
        self.source._transport_adapter_ref = None
        await self.dispatch_busy_dm()
        await self.drain()
        self.bind(user_id='other')
        self.assertIn('error', await self.send('msg-B'))
        self.bind(user_id='sender')
        self.live.return_value = self.runner, SimpleNamespace(platform=self.source.platform, is_connected=True)
        self.assertIn('error', await self.send('msg-B'))
        self.live.return_value = self.runner, self.adapter
        self.assertIn('error', await self.send('msg-A'))
        self.assertIn('error', await self.send('initial'))
        self.assertTrue((await self.send('msg-B'))['success'])
        self.reply.assert_awaited_once_with(self.adapter, 'chat-A', 'sender', 'msg-B', 'answer', ANY)

    async def test_steer_requires_a_drain_before_either_reply(self):
        await self.dispatch_busy_dm()
        self.assertIn('error', await self.send('initial'))
        self.assertIn('error', await self.send('msg-B'))
        self.reply.assert_not_called()
        await self.drain()
        self.assertIn('error', await self.send('msg-A'))
        first = await asyncio.to_thread(lambda: asyncio.run(self.send('initial')))
        self.assertTrue(first['success'])
        self.assertNotIn('[SILENT]', str(first))
        last = await self.send('msg-B', 'second')
        self.assertTrue(last['success'])
        self.assertIn('[SILENT]', last['next'])
        self.assertIn('new messages', last['next'])
        self.assertEqual(self.reply.await_args_list, [
            call(self.adapter, 'chat-A', 'sender', 'msg-A', 'answer', ANY),
            call(self.adapter, 'chat-A', 'sender', 'msg-B', 'second', ANY),
        ])

    async def test_reload_between_busy_dispatch_and_drain_preserves_targets(self):
        await self.dispatch_busy_dm()
        self.reload_plugin()
        await self.drain()
        first = await self.send('initial')
        self.assertTrue(first.get('success'), first)
        self.assertNotIn('[SILENT]', first['next'])
        self.reload_plugin()
        result = await self.tool['handler']({'target': 'msg-B', 'emoji': '👍'})
        self.assertEqual(json.loads(result), {'success': True})
        self.react.assert_awaited_once_with(chat_id='chat-A', message_id='msg-B', emoji='👍')
        self.assertIn('[SILENT]', (await self.send('msg-B', 'second'))['next'])
        self.assertEqual(self.reply.await_args_list, [
            call(self.adapter, 'chat-A', 'sender', 'msg-A', 'answer', ANY),
            call(self.adapter, 'chat-A', 'sender', 'msg-B', 'second', ANY),
        ])

    async def test_unloaded_handlers_cannot_use_new_targets(self):
        old_handler = self.tool['handler']
        old_reply = self.invoke
        self.reload_plugin()
        await self.drain(self.inbound())
        result = await old_handler({'target': 'msg-B', 'emoji': '👍'})
        self.assertEqual(json.loads(result), {'error': 'photon_unavailable'})
        self.react.assert_not_called()
        reply = json.loads(await old_reply({'target': 'msg-B', 'text': 'answer'}))
        self.assertEqual(reply['error'], 'photon_unavailable')
        self.reply.assert_not_called()
        self.assertTrue((await self.send('msg-B'))['success'])

    async def test_reload_does_not_promote_pending_steers(self):
        self.inbound()
        self.reload_plugin()
        await self.assert_tapback_refused('msg-B')
        for target in ('msg-B', 'initial'):
            self.assertEqual((await self.send(target)).get('error'), 'no_matching_photon_target')
        self.reply.assert_not_called()

    async def test_reload_keeps_confirmed_and_timed_out_attempts(self):
        self.reply.side_effect = ['sent', TimeoutError()]
        self.assertTrue((await self.send('initial'))['success'])
        self.assertEqual((await self.send('initial', 'follow-up'))['error'], 'reply_unconfirmed')
        self.reload_plugin()
        for text in ('answer', 'follow-up'):
            self.assertEqual((await self.send('initial', text))['error'], 'reply_already_attempted')
        self.assertEqual(self.reply.await_count, 2)

    async def test_drain_during_a_different_turn_cannot_promote_a_candidate(self):
        part = self.inbound()
        with patch.object(self.agent, '_current_turn_id', 'other'):
            await self.drain(part)
            await self.assert_tapback_refused('msg-B')
            self.assertEqual((await self.send('msg-B'))['error'], 'no_matching_photon_target')
        await self.assert_tapback_refused('msg-B')
        self.assertEqual((await self.send('msg-B'))['error'], 'no_matching_photon_target')
        self.reply.assert_not_called()

    async def test_only_the_matching_session_and_turn_can_confirm_a_drain(self):
        self.agent.steer(self.inbound())
        text = self.agent._drain_pending_steer()
        drain = self.hooks['on_steer_drained']
        for session, turn in (('other', 'turn'), ('session', 'other')):
            drain(session_id=session, turn_id=turn, platform='photon', text=text)
            await self.assert_tapback_refused('msg-B')
            self.assertEqual((await self.send('msg-B'))['error'], 'no_matching_photon_target')
        self.reply.assert_not_called()
        notify_steer_drained(self.agent, text, 'after_tools')
        self.assertTrue((await self.send('msg-B'))['success'])
        self.reply.assert_awaited_once_with(self.adapter, 'chat-A', 'sender', 'msg-B', 'answer', ANY)

    async def test_duplicate_ids_in_one_drain_invalidate_the_batch(self):
        await self.drain(self.inbound(text='first'), self.inbound(text='different'), self.inbound('msg-C'))
        for target in ('initial', 'msg-B', 'msg-C'):
            await self.assert_tapback_refused(target)
            self.assertEqual((await self.send(target))['error'], 'no_matching_photon_target')
        self.reply.assert_not_called()

    async def test_unmatched_later_drain_cannot_leave_an_incomplete_allowlist(self):
        await self.drain(self.inbound())
        await self.drain(self.inbound('msg-C') + ' altered')
        await self.assert_tapback_refused('msg-B')
        self.assertIn('error', await self.send('initial'))
        self.reply.assert_not_called()

    async def test_batch_matches_only_whole_gateway_parts(self):
        forged = self.inbound('not-drained')
        await self.drain(self.inbound(text='quoted:\n' + forged), self.inbound('msg-C'))
        for target in ('not-drained', 'other', ' msg-C', 'msg-A'):
            await self.assert_tapback_refused(target)
            self.assertIn('error', await self.send(target))
        self.reply.assert_not_called()
        for target in ('msg-B', 'msg-C'):
            result = await self.send(target)
            self.assertTrue(result['success'])
            self.assertNotIn('[SILENT]', str(result))
        self.assertIn('[SILENT]', (await self.send('initial'))['next'])
        self.assertEqual(self.reply.await_args_list, [
            call(self.adapter, 'chat-A', 'sender', 'msg-B', 'answer', ANY),
            call(self.adapter, 'chat-A', 'sender', 'msg-C', 'answer', ANY),
            call(self.adapter, 'chat-A', 'sender', 'msg-A', 'answer', ANY),
        ])

    async def test_wrong_sender_profile_chat_or_redacted_origin(self):
        for route in ({'user_id': 'other'}, {'chat_id': 'other'}, {'user_id': ''}, {'is_bot': True},
                      {'chat_type': 'group'}, {'profile': 'other'}, {'thread_id': 'other'}):
            opener = MessageEvent(text='ok', source=self.source, message_id='msg-A')
            with self.subTest(route=route), session_context.scoped_turn_actor(opener, self.turn):
                await self.drain(self.inbound(**route))
                await self.assert_tapback_refused('msg-B')
                self.assertIn('error', await self.send('msg-B'))
        with patch('gateway.session._should_redact_pii', return_value=True):
            await self.drain(self.inbound())
        await self.assert_tapback_refused('msg-B')
        self.assertIn('error', await self.send('initial'))
        self.reply.assert_not_called()

    async def test_live_permission_actor_and_silence_required(self):
        await self.drain(self.inbound())
        self.grant.return_value = False
        self.assertEqual((await self.send('initial'))['error'], 'gateway.platform_actions not granted')
        self.grant.return_value = True
        with delegated_child_context():
            self.assertEqual((await self.send('initial'))['error'], 'no_current_photon_dm')
            await self.assert_tapback_refused('msg-B')
        for value in (False, None, 1):
            with self.subTest(allow_silence=value), patch.object(self.runner, '_room_allow_silence', return_value=value):
                self.assertEqual((await self.send('initial'))['error'], 'allow_silence_required')
        self.bind(user_id='other')
        await self.assert_tapback_refused('msg-B')
        self.assertEqual((await self.send('initial'))['error'], 'no_matching_photon_target')
        self.reply.assert_not_called()
        self.bind(user_id='sender')
        self.assertTrue((await self.send('initial'))['success'])

    async def test_named_profile_and_queued_opener_are_isolated(self):
        self.profile.return_value = 'work'
        self.source.profile = 'work'
        self.bind(profile='work', user_id='sender')
        await self.drain(self.inbound(profile='work'))
        queued = MessageEvent(text='queued', message_id='msg-Q', source=SessionSource(
            self.source.platform, 'chat-A', message_id='msg-Q', profile='work', user_id='sender'))
        queued.source._transport_adapter_ref = self.source._transport_adapter_ref
        with session_context.scoped_turn_actor(queued, self.turn):
            await self.assert_tapback_refused('msg-B')
            self.assertIn('error', await self.send('msg-B'))
            await self.drain(self.inbound('msg-C', profile='work'))
            self.assertTrue((await self.send('initial'))['success'])
        self.reply.assert_awaited_once_with(self.adapter, 'chat-A', 'sender', 'msg-Q', 'answer', ANY)
        self.assertIn('error', await self.send('msg-C'))
        self.turn.clear()
        await self.assert_tapback_refused('msg-B')
        self.assertIn('error', await self.send('msg-B'))
        self.reply.assert_awaited_once()

    async def test_strict_args_and_no_destination(self):
        tool = self.tools['photon_reply']
        self.assertTrue(tool['strict_args'])
        self.assertEqual(tool['default_platforms'], ('photon',))
        schema = tool['schema']['parameters']
        self.assertEqual(set(schema['required']), {'text', 'target'})
        self.assertEqual(set(schema['properties']), {'text', 'target'})
        self.assertFalse(schema['additionalProperties'])
        await self.drain(self.inbound())
        for args in (None, [], {}, {'text': 'answer'}, {'target': 'initial'},
                     {'target': 'initial', 'text': 'x', 'chat_id': 'other'},
                     {'target': ['initial'], 'text': 'x'}, {'target': 'initial', 'text': '  '}):
            with self.subTest(args=args):
                self.assertEqual(json.loads(await self.invoke(args))['error'], 'invalid_reply_arguments')
        self.reply.assert_not_called()

    async def test_no_repeat_on_timeout_or_missing_receipt(self):
        await self.drain(self.inbound())
        self.reply.side_effect = [TimeoutError('private details'), None]
        for target in ('initial', 'msg-B'):
            for error in ('reply_unconfirmed', 'reply_already_attempted'):
                with self.subTest(target=target, error=error):
                    result = await self.send(target)
                    self.assertEqual(result['error'], error)
                    self.assertIn('Never retry', result['next'])
                    self.assertNotIn('private', str(result))
                    self.assertNotIn('[SILENT]', str(result))
        self.assertEqual(self.reply.await_args_list, [
            call(self.adapter, 'chat-A', 'sender', 'msg-A', 'answer', ANY),
            call(self.adapter, 'chat-A', 'sender', 'msg-B', 'answer', ANY),
        ])

    async def test_uncertain_then_confirmed_does_not_prompt_a_repeat(self):
        await self.drain(self.inbound())
        self.reply.side_effect = [TimeoutError(), 'confirmed']
        self.assertIn('uncertain', (await self.send('initial'))['next'])
        last = await self.send('msg-B')
        self.assertTrue(last['success'])
        self.assertIn('uncertain', last['next'])
        self.assertIn('unattempted', last['next'])
        self.assertNotIn('[SILENT]', last['next'])

    async def test_steer_after_a_completed_pair_gets_its_own_reply(self):
        await self.drain(self.inbound())
        await self.send('initial')
        third = self.inbound('msg-C')
        self.assertIn('new messages', (await self.send('msg-B'))['next'])
        await self.drain(third)
        self.assertIn('[SILENT]', (await self.send('msg-C'))['next'])
        self.assertEqual(self.reply.await_count, 3)

    async def test_confirmed_follow_up_does_not_clear_uncertain_delivery(self):
        self.reply.side_effect = [TimeoutError(), 'confirmed']
        self.assertIn('error', await self.send('initial'))
        follow_up = await self.send('initial', 'follow-up')
        self.assertTrue(follow_up['success'])
        self.assertIn('uncertain', follow_up['next'])
        self.assertNotIn('[SILENT]', follow_up['next'])
        self.assertEqual((await self.send('initial'))['error'], 'reply_already_attempted')
        self.assertEqual(self.reply.await_count, 2)

    async def test_no_repeat_while_pending_or_after_success(self):
        await self.drain(self.inbound())
        started, release = asyncio.Event(), asyncio.Event()

        async def slow(*args):
            started.set()
            await release.wait()
            return 'sent'

        self.reply.side_effect = slow
        first = asyncio.create_task(self.send('initial'))
        await asyncio.wait_for(started.wait(), timeout=2)
        self.reply.side_effect = None
        try:
            self.assertIn('error', await asyncio.wait_for(self.send('initial'), timeout=2))
            self.assertTrue((await self.send('msg-B'))['success'])
            follow_up = await self.send('initial', 'follow-up')
            self.assertTrue(follow_up['success'])
            self.assertNotIn('[SILENT]', follow_up['next'])
        finally:
            release.set()
        completed = await first
        self.assertTrue(completed['success'])
        self.assertIn('[SILENT]', completed['next'])
        self.assertIn('error', await self.send('initial'))
        self.assertEqual(self.reply.await_count, 3)

    async def test_explicit_steer_matches_gateway_command_arguments(self):
        part = self.inbound(text='/steer next')
        await self.drain(part.removesuffix('/steer next') + 'next')
        self.assertTrue((await self.send('msg-B'))['success'])
        self.reply.assert_awaited_once_with(self.adapter, 'chat-A', 'sender', 'msg-B', 'answer', ANY)

    async def test_mixed_sender_blocks_both_actions(self):
        await self.drain(self.inbound())
        self.event.absorb_turn_input(MessageEvent(text='another', source=self.source, user_id='other'))
        result = json.loads(await self.tools['photon_react']['handler']({'emoji': '👍'}))
        self.assertIn('error', result)
        for target in ('initial', 'msg-B'):
            self.assertEqual((await self.send(target))['error'], 'ambiguous_photon_target')
        self.react.assert_not_called()
        self.reply.assert_not_called()

    async def test_different_live_adapter_is_refused(self):
        await self.drain(self.inbound())
        other = SimpleNamespace(platform=self.source.platform, is_connected=True,
                                add_reaction=self.react, remove_reaction=self.unreact)
        self.live.return_value = (self.runner, other)
        await self.assert_tapback_refused('msg-B')
        self.assertIn('error', await self.send('initial'))
        self.reply.assert_not_called()

    async def test_raw_notification_is_not_a_drain(self):
        notify_steer_drained(self.agent, self.inbound(), 'after_tools')
        await self.assert_tapback_refused('msg-B')
        self.assertIn('error', await self.send('initial'))
        self.reply.assert_not_called()

    def use_reply_pipe(self):
        self.transport.stop()
        self.adapter._project_id, self.adapter._project_secret = 'project', 'test-secret'
        self.adapter._node_bin = '/node'
        self.adapter._record_sent_message = Mock()
        sidecar = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (sidecar / 'node_modules' / 'spectrum-ts').mkdir(parents=True)
        self.enterContext(patch('plugins.platforms.photon.sidecar_paths._sidecar_dir', return_value=sidecar))
        self.record = self.enterContext(patch('plugins.platforms.photon.adapter._record_sent_text_async'))
        self.process = Mock(returncode=None, stdin=Mock(drain=AsyncMock()))
        self.process.stdout.readline = AsyncMock()
        self.spawn = self.enterContext(patch('asyncio.create_subprocess_exec', return_value=self.process))
        return sidecar

    async def test_transport_sends_credentials_only_in_the_first_frame(self):
        sidecar = self.use_reply_pipe()
        await self.drain(self.inbound())

        def receive():
            frame = json.loads(self.process.stdin.write.call_args.args[0])
            return json.dumps({'id': frame['id'], 'sentMessageId': 'sent-id'}).encode() + b'\n'

        self.process.stdout.readline.side_effect = receive
        self.assertTrue((await self.send('initial'))['success'])
        self.spawn.assert_awaited_once_with(
            '/node', str(Path(__file__).resolve().with_name('reply.mjs')), cwd=sidecar, env={},
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
        )
        first = json.loads(self.process.stdin.write.call_args.args[0])
        request_id = first.pop('id')
        self.assertTrue(request_id)
        self.assertEqual(first, {
            'projectId': 'project', 'projectSecret': 'test-secret', 'chatId': 'chat-A',
            'senderId': 'sender', 'messageId': 'msg-A', 'text': 'answer',
        })
        stale = json.dumps({'id': request_id, 'sentMessageId': 'stale'}).encode()
        self.process.stdout.readline.reset_mock()
        self.process.stdout.readline.side_effect = [stale + b'\n']
        self.assertEqual((await self.send('msg-B')).get('error'), 'reply_unconfirmed')
        self.process.stdout.readline.assert_awaited_once()
        self.assertEqual(self.process.stdin.write.call_count, 2)
        second = json.loads(self.process.stdin.write.call_args.args[0])
        self.assertNotEqual(second.pop('id'), request_id)
        self.assertEqual(second, {'chatId': 'chat-A', 'senderId': 'sender', 'messageId': 'msg-B', 'text': 'answer'})
        self.process.kill.assert_called_once()
        self.adapter._record_sent_message.assert_called_once_with('sent-id')
        self.record.assert_awaited_once_with('chat-A', 'sent-id', 'answer')

    async def test_invalid_receipt_discards_the_pipe_without_recording_or_replaying(self):
        self.use_reply_pipe()
        for receipt, ending in (('valid-id', b''), (' ', b'\n'), (42, b'\n'), ('a\nb', b'\n'), ('a\rb', b'\n')):
            with self.subTest(receipt=receipt, ending=ending):
                def receive():
                    frame = json.loads(self.process.stdin.write.call_args.args[0])
                    return json.dumps({'id': frame['id'], 'sentMessageId': receipt}).encode() + ending

                self.process.stdout.readline.side_effect = receive
                text = f'answer {receipt!r}'
                self.assertEqual((await self.send('initial', text)).get('error'), 'reply_unconfirmed')
                self.assertEqual((await self.send('initial', text))['error'], 'reply_already_attempted')
                self.spawn.assert_awaited_once()
                self.process.stdin.write.assert_called_once()
                self.process.kill.assert_called_once()
                self.process.reset_mock()
                self.spawn.reset_mock()
        self.adapter._record_sent_message.assert_not_called()
        self.record.assert_not_called()

    async def test_worker_rechecks_authority_after_spawn_before_writing(self):
        self.use_reply_pipe()
        for change, revoke in (
            ('grant', patch('hermes_cli.plugin_capabilities.plugin_capability_granted', return_value=False)),
            ('silence', patch.object(self.runner, '_room_allow_silence', return_value=False)),
            ('adapter', patch('gateway.outbound.senders._live_adapter', return_value=(self.runner, None))),
            ('turn', patch.object(self.agent, '_current_turn_id', 'next-turn')),
            ('credentials', patch.object(self.adapter, '_project_secret', 'rotated')),
        ):
            with self.subTest(change=change), contextlib.ExitStack() as stack:
                def spawn(*args, **kwargs):
                    stack.enter_context(revoke)
                    return self.process

                self.spawn.side_effect = spawn
                result = await self.send('initial', change)
                self.assertEqual(result['error'], 'reply_unconfirmed')
                self.spawn.assert_awaited_once()
                self.process.stdin.write.assert_not_called()
                self.process.kill.assert_called_once()
                self.process.reset_mock()
                self.spawn.reset_mock()
        self.adapter._record_sent_message.assert_not_called()
        self.record.assert_not_called()

    def use_worker(self):
        self.transport.stop()
        self.adapter._project_id, self.adapter._project_secret = 'offline', 'first'
        self.adapter._node_bin = shutil.which('node')
        if not self.adapter._node_bin:
            self.skipTest('Node.js required for worker tests')
        self.adapter._record_sent_message = Mock()
        sidecar = Path(self.enterContext(tempfile.TemporaryDirectory()))
        sdk = sidecar / 'node_modules' / 'spectrum-ts'
        (sdk / 'providers').mkdir(parents=True)
        (sdk / 'providers' / 'imessage.js').write_text('exports.imessage = {config: () => ({__definition: {}})};')
        (sdk / 'index.js').write_text(r"""
            const log = event => require('node:fs').appendFileSync('events', event + '\n');
            exports.definePlatform = () => Object.assign(app => app, {config: () => ({})});
            exports.text = body => body;
            exports.Spectrum = ({projectSecret}) => ({
              stop: () => log('close'),
              space: { get: id => ({
                id, type: 'dm',
                getMessage: mid => ({
                  id: mid, direction: 'inbound', space: {id, type: 'dm'},
                  sender: {id: 'sender', service: 'iMessage'},
                  reply(body) {
                    log(body);
                    if (body === 'crash') process.exit(1);
                    if (body === 'hang') return new Promise(() => {});
                    return {id: [projectSecret, mid, body].join(':'), direction: 'outbound', isSent: true, sendErrorCode: 0};
                  },
                }),
              }) },
            });
        """)
        self.events = sidecar / 'events'
        self.enterContext(patch('plugins.platforms.photon.sidecar_paths._sidecar_dir', return_value=sidecar))
        self.record = self.enterContext(patch('plugins.platforms.photon.adapter._record_sent_text_async'))
        self.children = []
        spawn = asyncio.create_subprocess_exec

        async def start(*args, **kwargs):
            child = await spawn(*args, **kwargs)
            self.children.append(child)
            return child

        async def cleanup():
            self.unload()
            for child in self.children:
                await asyncio.wait_for(child.wait(), 4)

        self.enterContext(patch('asyncio.create_subprocess_exec', start))
        self.addAsyncCleanup(cleanup)

    async def test_worker_serializes_receipts_rotates_credentials_and_stops_on_unload(self):
        self.use_worker()
        await self.drain(self.inbound())
        answers = await asyncio.gather(self.send('initial', 'a'), self.send('msg-B', 'b'))
        self.assertTrue(all(answer.get('success') for answer in answers), answers)
        self.assertEqual(len(self.children), 1)
        self.assertCountEqual(self.record.await_args_list, [
            call('chat-A', 'first:msg-A:a', 'a'), call('chat-A', 'first:msg-B:b', 'b'),
        ])
        self.adapter._project_secret = 'second'
        self.assertTrue((await self.send('initial', 'c'))['success'])
        self.record.assert_awaited_with('chat-A', 'second:msg-A:c', 'c')
        self.assertEqual(len(self.children), 2)
        self.assertEqual(await asyncio.wait_for(self.children[0].wait(), 4), 0)
        await asyncio.to_thread(self.unload)
        self.assertEqual(await asyncio.wait_for(self.children[1].wait(), 4), 0)
        self.assertIn('error', await self.send('initial', 'd'))
        self.assertEqual(self.events.read_text().splitlines().count('close'), 2)

    async def test_another_adapter_with_the_same_credentials_gets_a_separate_worker(self):
        self.use_worker()
        self.assertTrue((await self.send('initial', 'a'))['success'])
        original = self.adapter
        self.adapter = Mock(platform=original.platform, is_connected=True, _node_bin=original._node_bin,
                            _project_id=original._project_id, _project_secret=original._project_secret)
        self.live.return_value = self.runner, self.adapter
        self.source._transport_adapter_ref = weakref.ref(self.adapter)
        opener = MessageEvent(text='new', source=self.source, message_id='msg-A')
        with session_context.scoped_turn_actor(opener, self.turn):
            self.assertTrue((await self.send('initial', 'b'))['success'])
        self.assertEqual(len(self.children), 2)
        original._record_sent_message.assert_called_once_with('first:msg-A:a')
        self.adapter._record_sent_message.assert_called_once_with('first:msg-A:b')

    async def test_worker_stops_when_the_adapter_is_collected(self):
        self.adapter = Mock(platform=self.source.platform, is_connected=True)
        self.source._transport_adapter_ref = weakref.ref(self.adapter)
        self.live.return_value = self.runner, self.adapter
        self.use_worker()
        self.assertTrue((await self.send('initial', 'a'))['success'])
        self.live.return_value = self.runner, None
        self.adapter = None
        gc.collect()
        self.assertIsNone(self.source._transport_adapter_ref())
        self.assertEqual(await asyncio.wait_for(self.children[0].wait(), 4), 0)
        self.assertEqual(self.events.read_text().splitlines(), ['a', 'close'])

    async def test_failed_worker_never_replays_and_new_worker_expires(self):
        self.use_worker()
        self.plugin._REPLY_IDLE = 0.05
        self.assertEqual((await self.send('initial', 'crash'))['error'], 'reply_unconfirmed')
        self.assertEqual((await self.send('initial', 'crash'))['error'], 'reply_already_attempted')
        self.assertTrue((await self.send('initial', 'new'))['success'])
        self.assertEqual(len(self.children), 2)
        self.assertEqual(await asyncio.wait_for(self.children[1].wait(), 4), 0)
        self.assertEqual(self.events.read_text().splitlines(), ['crash', 'new', 'close'])

    async def test_worker_timeout_or_cancellation_discards_the_pipe(self):
        self.use_worker()
        self.assertTrue((await self.send('initial', 'warm'))['success'])
        with patch.object(self.plugin, '_REPLY_TIMEOUT', 0.2):
            self.assertEqual((await self.send('initial', 'hang'))['error'], 'reply_unconfirmed')
        await asyncio.wait_for(self.children[0].wait(), 4)
        self.assertEqual((await self.send('initial', 'hang'))['error'], 'reply_already_attempted')
        await self.drain(self.inbound())
        pending = asyncio.create_task(self.send('msg-B', 'hang'))
        async with asyncio.timeout(4):
            while self.events.read_text().splitlines().count('hang') < 2:
                await asyncio.sleep(0.01)
        admitted = asyncio.Event()

        def allow_silence(source):
            admitted.set()
            return True

        self.runner._room_allow_silence = allow_silence
        with patch.object(self.plugin, '_REPLY_TIMEOUT', 0.05):
            queued = asyncio.create_task(self.send('initial', 'stale'))
            await asyncio.wait_for(admitted.wait(), 4)
            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(asyncio.shield(queued), 0.1)
        self.grant.return_value = False
        pending.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await pending
        self.assertEqual((await queued)['error'], 'reply_unconfirmed')
        await asyncio.wait_for(self.children[1].wait(), 4)
        self.assertEqual(self.events.read_text().splitlines(), ['warm', 'hang', 'hang'])
