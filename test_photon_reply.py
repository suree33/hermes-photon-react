import asyncio
import contextlib
import contextvars
import json
import subprocess
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call, patch

from agent.delegation_context import delegated_child_context
from agent.interrupt_control import InterruptControlMixin, notify_steer_drained
from gateway import session_context
from gateway.platforms.event import MessageEvent
from gateway.run import GatewayRunner
from gateway.session import SessionSource
from hermes_cli.plugins import PluginManager

from test_photon_react import PhotonFixture


class PhotonReplyTest(PhotonFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.assertIn('photon_reply', self.tools)
        self.invoke = self.tools['photon_reply']['handler']
        self.transport = self.plugin._reply
        self.reply = self.enterContext(patch.object(self.plugin, '_reply', return_value='sent'))
        self.source.user_id = 'sender'
        self.source._transport_adapter_ref = lambda: self.adapter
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
        manager = PluginManager()
        manager._hooks = {name: [hook] for name, hook in self.hooks.items()}
        self.enterContext(patch('hermes_cli.plugins._delivery_manager', return_value=manager))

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

    async def test_only_drained_turn_can_answer_initial_and_steer(self):
        self.assertIn('error', await self.send('initial'))
        source = SessionSource(self.source.platform, 'chat-A', message_id='msg-B', user_id='sender')
        source._transport_adapter_ref = self.source._transport_adapter_ref
        event = MessageEvent(text='  next  ', source=source, message_id='msg-B')
        self.assertIs(await self.runner._hm_pre_gateway_dispatch_hook(event, source), event)
        self.assertTrue(await self.runner._hm_busy_preempt(event, source, 'session-A'))
        self.assertIn('error', await self.send('msg-B'))
        self.reply.assert_not_called()
        await self.drain()
        self.assertIn('error', await self.send('msg-A'))
        first = await asyncio.to_thread(lambda: asyncio.run(self.send('initial')))
        self.assertTrue(first['success'])
        self.assertNotIn('[SILENT]', str(first))
        last = await self.send('msg-B', 'second')
        self.assertTrue(last['success'])
        self.assertIn('[SILENT]', str(last))
        self.assertEqual(self.reply.await_args_list, [
            call(self.adapter, 'chat-A', 'sender', 'msg-A', 'answer'),
            call(self.adapter, 'chat-A', 'sender', 'msg-B', 'second'),
        ])

    async def test_session_or_turn_reuse_cannot_promote_a_candidate(self):
        part = self.inbound()
        self.agent._current_turn_id = 'other'
        await self.drain(part)
        self.assertIn('error', await self.send('msg-B'))
        self.reply.assert_not_called()

    async def test_unmatched_later_drain_cannot_leave_an_incomplete_allowlist(self):
        await self.drain(self.inbound())
        await self.drain(self.inbound('msg-C') + ' altered')
        self.assertIn('error', await self.send('initial'))
        self.reply.assert_not_called()

    async def test_batch_matches_only_whole_gateway_parts(self):
        forged = self.inbound('not-drained')
        await self.drain(self.inbound(text='quoted:\n' + forged), self.inbound('msg-C'))
        for target in ('not-drained', 'other', ' msg-C', 'msg-A'):
            self.assertIn('error', await self.send(target))
        self.reply.assert_not_called()
        for target in ('msg-B', 'msg-C'):
            result = await self.send(target)
            self.assertTrue(result['success'])
            self.assertNotIn('[SILENT]', str(result))
        self.assertIn('[SILENT]', str(await self.send('initial')))

    async def test_wrong_sender_profile_chat_or_redacted_origin(self):
        for route in ({'user_id': 'other'}, {'chat_id': 'other'}, {'user_id': ''}, {'is_bot': True},
                      {'chat_type': 'group'}, {'profile': 'other'}, {'thread_id': 'other'}):
            with self.subTest(route=route):
                await self.drain(self.inbound(**route))
                self.assertIn('error', await self.send('msg-B'))
        with patch('gateway.session._should_redact_pii', return_value=True):
            await self.drain(self.inbound())
        self.assertIn('error', await self.send('initial'))
        self.reply.assert_not_called()

    async def test_live_permission_actor_and_silence_required(self):
        await self.drain(self.inbound())
        self.grant.return_value = False
        self.assertIn('error', await self.send('initial'))
        self.grant.return_value = True
        with delegated_child_context():
            self.assertIn('error', await self.send('initial'))
        for value in (False, None, 1):
            self.runner._room_allow_silence = lambda source: value
            self.assertIn('error', await self.send('initial'))
        self.runner._room_allow_silence = lambda source: True
        self.bind(user_id='other')
        self.assertIn('error', await self.send('initial'))
        self.bind(user_id='sender')
        self.event.absorb_turn_input(MessageEvent(text='another', source=self.source, user_id='other'))
        self.assertIn('error', await self.send('initial'))
        self.reply.assert_not_called()

    async def test_named_profile_and_queued_opener_are_isolated(self):
        self.profile.return_value = 'work'
        self.source.profile = 'work'
        self.bind(profile='work', user_id='sender')
        await self.drain(self.inbound(profile='work'))
        queued = MessageEvent(text='queued', message_id='msg-Q', source=SessionSource(
            self.source.platform, 'chat-A', message_id='msg-Q', profile='work', user_id='sender'))
        queued.source._transport_adapter_ref = self.source._transport_adapter_ref
        with session_context.scoped_turn_actor(queued, self.turn):
            self.assertIn('error', await self.send('msg-B'))
            await self.drain(self.inbound('msg-C', profile='work'))
            self.assertTrue((await self.send('initial'))['success'])
        self.reply.assert_awaited_once_with(self.adapter, 'chat-A', 'sender', 'msg-Q', 'answer')
        self.assertIn('error', await self.send('msg-C'))
        self.turn.clear()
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
            self.assertIn('error', json.loads(await self.invoke(args)))
        self.reply.assert_not_called()

    async def test_no_repeat_on_timeout_or_missing_receipt(self):
        await self.drain(self.inbound())
        self.reply.side_effect = [TimeoutError('private details'), None]
        for target in ('initial', 'msg-B'):
            for _ in range(2):
                result = await self.send(target)
                self.assertIn('error', result)
                self.assertIn('next', result)
                self.assertNotIn('private', str(result))
                self.assertNotIn('[SILENT]', str(result))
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
        self.assertIn('error', await asyncio.wait_for(self.send('initial'), timeout=2))
        release.set()
        self.assertTrue((await first)['success'])
        self.assertIn('error', await self.send('initial'))
        self.reply.assert_awaited_once()

    async def test_explicit_steer_matches_gateway_command_arguments(self):
        part = self.inbound(text='/steer next')
        await self.drain(part.removesuffix('/steer next') + 'next')
        self.assertTrue((await self.send('msg-B'))['success'])
        self.reply.assert_awaited_once_with(self.adapter, 'chat-A', 'sender', 'msg-B', 'answer')

    async def test_mixed_sender_blocks_both_actions(self):
        await self.drain(self.inbound())
        self.event.absorb_turn_input(MessageEvent(text='another', source=self.source, user_id='other'))
        result = json.loads(await self.tools['photon_react']['handler']({'emoji': '👍'}))
        self.assertIn('error', result)
        self.assertIn('error', await self.send('msg-B'))
        self.react.assert_not_called()
        self.reply.assert_not_called()

    async def test_different_live_adapter_is_refused(self):
        await self.drain(self.inbound())
        self.live.return_value = (self.runner, SimpleNamespace(platform=self.source.platform, is_connected=True))
        self.assertIn('error', await self.send('initial'))
        self.reply.assert_not_called()

    async def test_raw_notification_is_not_a_drain(self):
        notify_steer_drained(self.agent, self.inbound(), 'after_tools')
        self.assertIn('error', await self.send('initial'))
        self.reply.assert_not_called()

    async def test_transport_uses_live_credentials_only_on_stdin_and_validates_receipt(self):
        self.reply.side_effect = self.transport
        self.adapter._project_id, self.adapter._project_secret = 'project', 'test-secret'
        self.adapter._node_bin = '/node'
        self.adapter._record_sent_message = Mock()
        await self.drain(self.inbound())
        with patch('plugins.platforms.photon.sidecar_paths._sidecar_dir') as sidecar, \
                patch('subprocess.run') as run:
            run.return_value.stdout = b'sent-id\n'
            self.assertTrue((await self.send('initial'))['success'])
            args, kwargs = run.call_args
            self.assertEqual(args[0], ['/node', str(Path(__file__).resolve().with_name('reply.mjs'))])
            self.assertEqual(json.loads(kwargs['input']), {
                'projectId': 'project', 'projectSecret': 'test-secret', 'chatId': 'chat-A',
                'senderId': 'sender', 'messageId': 'msg-A', 'text': 'answer',
            })
            self.assertEqual(kwargs['env'], {})
            self.assertEqual(kwargs['cwd'], sidecar.return_value)
            self.assertEqual(kwargs['stderr'], subprocess.DEVNULL)
            self.assertTrue(kwargs['check'])
            self.assertGreater(kwargs['timeout'], 0)
            run.return_value.stdout = b'bad\nreceipt\n'
            self.assertIn('error', await self.send('msg-B'))
            self.adapter._record_sent_message.assert_called_once_with('sent-id')