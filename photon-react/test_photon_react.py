"""Run with Hermes' Python: python -B -m unittest discover -s photon-react."""

import asyncio
import importlib.util
import json
import os
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from gateway import session_context
from gateway.config import Platform
from gateway.platforms.event import MessageEvent
from gateway.session import SessionSource
from gateway.session_state import TurnState


class PhotonReactTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        path = Path(__file__).with_name('__init__.py')
        self.assertTrue(path.is_file(), 'Missing plugin entry point')
        spec = importlib.util.spec_from_file_location('photon_react', path)
        plugin = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(plugin)
        ctx = Mock(plugin_id='photon-react')
        plugin.register(ctx)
        ctx.register_tool.assert_called_once()
        self.tool = ctx.register_tool.call_args.kwargs
        self.invoke = self.tool['handler']

    async def asyncSetUp(self):
        self.source = SessionSource(Platform('photon'), 'chat-A', message_id='msg-A')
        self.event = MessageEvent(text='ok', source=self.source, message_id='msg-A')
        self.turn = TurnState(event=self.event, agent=object())
        self.bind()
        self.addCleanup(session_context.clear_session_vars, [])
        self.loop = asyncio.get_running_loop()
        self.runner = SimpleNamespace(
            _gateway_loop=self.loop,
            _peek_session_state=lambda key: SimpleNamespace(turn=self.turn) if key == 'session-A' else None,
        )
        self.react = AsyncMock(return_value={'success': True})
        self.adapter = SimpleNamespace(platform=Platform('photon'), is_connected=True, add_reaction=self.react)
        self.live = self.enterContext(patch('gateway.outbound.senders._live_adapter',
                                             return_value=(self.runner, self.adapter)))
        self.profile = self.enterContext(patch('hermes_cli.profiles.get_active_profile_name', return_value='default'))
        self.grant = self.enterContext(patch('hermes_cli.plugin_capabilities.plugin_capability_granted',
                                              return_value=True))

    def bind(self, **overrides):
        values = dict(platform='photon', chat_type='dm', chat_id='chat-A', message_id='msg-A',
                      session_key='session-A', profile='', turn_event=self.event)
        session_context.set_session_vars(**{**values, **overrides})

    async def test_worker_reacts_on_gateway_loop_with_exact_ids(self):
        async def send(**kwargs):
            self.assertIs(asyncio.get_running_loop(), self.loop)
            return {'success': True, 'message_id': 'msg-A'}

        self.react.side_effect = send
        result = await asyncio.to_thread(lambda: asyncio.run(self.invoke({'emoji': '❤️'})))
        self.assertEqual(json.loads(result), {'success': True})
        self.grant.assert_called_once_with('photon-react', 'gateway.platform_actions')
        self.live.assert_called_once_with(Platform('photon'), 'chat-A')
        self.react.assert_awaited_once_with(chat_id='chat-A', message_id='msg-A', emoji='❤️')

    async def assert_refused(self, args):
        result = json.loads(await self.invoke(args))
        self.assertEqual(set(result), {'error'})
        self.assertTrue(result['error'])
        self.react.assert_not_called()

    async def test_non_photon_or_missing_context(self):
        for changes in ({'platform': 'telegram'}, {'chat_type': 'group'}, {'profile': 'other'},
                        {'chat_id': ''}, {'message_id': ''}, {'message_id': '  '}, {'session_key': ''},
                        {'turn_event': None}, {'cron_session': '1'}, {'chat_id': 'wrong'},
                        {'message_id': 'wrong'}):
            with self.subTest(changes=changes):
                self.bind(**changes)
                await self.assert_refused({'emoji': '👍'})
        self.bind()
        self.profile.return_value = 'other'
        await self.assert_refused({'emoji': '👍'})

    async def test_no_process_environment_fallback(self):
        session_context.reset_session_vars()
        with patch.dict(os.environ, HERMES_SESSION_PLATFORM='photon', HERMES_SESSION_CHAT_TYPE='dm',
                        HERMES_SESSION_CHAT_ID='chat-A', HERMES_SESSION_MESSAGE_ID='msg-A'):
            await self.assert_refused({'emoji': '👍'})

    async def test_only_emoji_no_target_overrides(self):
        for key in ('chat_id', 'message_id', 'target', 'platform', 'profile', 'recipient'):
            await self.assert_refused({'emoji': '👍', key: 'override'})
        for args in ({}, None, [], {'emoji': ['👍']}, {'emoji': '👀'}, {'emoji': '👍 '}, {'emoji': '‼'}):
            await self.assert_refused(args)

    async def test_grant_required(self):
        self.grant.return_value = False
        await self.assert_refused({'emoji': '👍'})

    async def test_expired_or_redirected_turn(self):
        self.event.internal = True
        await self.assert_refused({'emoji': '👍'})
        self.event.internal = False
        self.event.reply_anchor_override = 'other'
        await self.assert_refused({'emoji': '👍'})
        self.event.reply_anchor_override = None
        self.turn.clear()
        await self.assert_refused({'emoji': '👍'})

    async def test_queued_turn_uses_its_own_id(self):
        source = SessionSource(Platform('photon'), 'chat-A', message_id='msg-B')
        follow_up = MessageEvent(text='next', source=source, message_id='msg-B')
        with session_context.scoped_turn_actor(follow_up, self.turn):
            self.assertEqual(json.loads(await self.invoke({'emoji': '😂'})), {'success': True})
        self.react.assert_awaited_once_with(chat_id='chat-A', message_id='msg-B', emoji='😂')

    async def test_queued_turn_cannot_omit_its_id(self):
        for value in (None, '', '  '):
            source = SessionSource(Platform('photon'), 'chat-A', message_id=value)
            follow_up = MessageEvent(text='next', source=source, message_id=value)
            with session_context.scoped_turn_actor(follow_up, self.turn):
                await self.assert_refused({'emoji': '😂'})

    async def test_unavailable_adapter_or_loop(self):
        self.adapter.is_connected = False
        await self.assert_refused({'emoji': '👍'})
        self.adapter.is_connected = True
        self.runner._gateway_loop = None
        await self.assert_refused({'emoji': '👍'})
        self.live.return_value = (None, None)
        await self.assert_refused({'emoji': '👍'})

    async def test_adapter_failure_returns_only_error(self):
        for outcome in ({'success': False, 'error': 'private'}, None, {}, RuntimeError('private')):
            self.react.side_effect = [outcome]
            result = json.loads(await self.invoke({'emoji': '❓'}))
            self.assertEqual(set(result), {'error'})
            self.assertNotIn('private', result['error'])
            self.react.assert_awaited_once()
            self.react.reset_mock()

    def test_registration(self):
        self.assertEqual(self.tool['name'], 'photon_react')
        self.assertEqual(self.tool['toolset'], 'photon_react')
        self.assertEqual(tuple(self.tool['default_platforms']), ('photon',))
        self.assertTrue(self.tool['is_async'])
        schema = self.tool['schema']
        self.assertEqual(schema['name'], 'photon_react')
        self.assertIn('[SILENT]', schema['description'])
        self.assertEqual(schema['parameters'], {
            'type': 'object', 'required': ['emoji'], 'additionalProperties': False,
            'properties': {'emoji': {'type': 'string', 'enum': ['❤️', '👍', '👎', '😂', '‼️', '❓']}},
        })
