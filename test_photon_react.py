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
from hermes_cli.plugins import PluginManager


class PhotonFixture(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.manager = PluginManager()
        self.register_plugin()

    def register_plugin(self):
        path = Path(__file__).with_name('__init__.py')
        self.assertTrue(path.is_file(), 'Missing plugin entry point')
        spec = importlib.util.spec_from_file_location('photon_react', path)
        plugin = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(plugin)
        ctx = Mock(plugin_id='photon-messaging', _manager=self.manager)
        plugin.register(ctx)
        self.unload = ctx.on_unload.call_args.args[0]
        self.plugin = plugin
        self.hooks = dict(call.args for call in ctx.register_hook.call_args_list)
        self.manager._hooks = {name: [hook] for name, hook in self.hooks.items()}
        self.tools = {call.kwargs['name']: call.kwargs for call in ctx.register_tool.call_args_list}
        self.tool = self.tools['photon_react']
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
        self.unreact = AsyncMock(return_value={'success': True})
        self.adapter = SimpleNamespace(platform=Platform('photon'), is_connected=True,
                                       add_reaction=self.react, remove_reaction=self.unreact)
        self.live = self.enterContext(patch('gateway.outbound.senders._live_adapter',
                                             return_value=(self.runner, self.adapter)))
        self.profile = self.enterContext(patch('hermes_cli.profiles.get_active_profile_name', return_value='default'))
        self.grant = self.enterContext(patch('hermes_cli.plugin_capabilities.plugin_capability_granted',
                                              return_value=True))

    def bind(self, **overrides):
        values = dict(platform='photon', chat_type='dm', chat_id='chat-A', message_id='msg-A',
                      session_key='session-A', profile='', turn_event=self.event)
        session_context.set_session_vars(**{**values, **overrides})


class PhotonReactTest(PhotonFixture):
    def test_registration_without_a_live_manager(self):
        ctx = Mock(spec=['register_system_prompt_section', 'on_unload', 'register_hook', 'register_tool'])
        self.plugin.register(ctx)
        self.assertEqual({c.kwargs['name'] for c in ctx.register_tool.call_args_list}, {'photon_reply', 'photon_react'})

    async def test_worker_reacts_on_gateway_loop_with_exact_ids(self):
        async def send(**kwargs):
            self.assertIs(asyncio.get_running_loop(), self.loop)
            return {'success': True, 'message_id': 'msg-A'}

        self.react.side_effect = send
        result = await asyncio.to_thread(lambda: asyncio.run(self.invoke({'emoji': '❤️'})))
        self.assertEqual(json.loads(result), {'success': True})
        self.grant.assert_called_once_with('photon-messaging', 'gateway.platform_actions')
        self.live.assert_called_once_with(Platform('photon'), 'chat-A')
        self.react.assert_awaited_once_with(chat_id='chat-A', message_id='msg-A', emoji='❤️')
        self.unreact.assert_not_called()

    async def test_worker_removes_on_gateway_loop_with_exact_ids(self):
        async def remove(**kwargs):
            self.assertIs(asyncio.get_running_loop(), self.loop)
            self.assertEqual(kwargs, {'chat_id': 'chat-A', 'message_id': 'msg-A'})
            return {'success': True, 'message_id': 'msg-A'}

        self.unreact.side_effect = remove
        result = await asyncio.to_thread(lambda: asyncio.run(self.invoke({'remove': True})))
        self.assertEqual(json.loads(result), {'success': True})
        self.grant.assert_called_once_with('photon-messaging', 'gateway.platform_actions')
        self.live.assert_called_once_with(Platform('photon'), 'chat-A')
        self.unreact.assert_awaited_once_with(chat_id='chat-A', message_id='msg-A')
        self.react.assert_not_called()

    async def assert_refused(self, args):
        result = json.loads(await self.invoke(args))
        self.assertEqual(set(result), {'error'})
        self.assertTrue(result['error'])
        self.react.assert_not_called()
        self.unreact.assert_not_called()

    async def test_non_photon_or_missing_context(self):
        for changes in ({'platform': 'telegram'}, {'chat_type': 'group'}, {'profile': 'other'},
                        {'chat_id': ''}, {'message_id': ''}, {'message_id': '  '}, {'session_key': ''},
                        {'turn_event': None}, {'cron_session': '1'}, {'chat_id': 'wrong'},
                        {'message_id': 'wrong'}):
            with self.subTest(changes=changes):
                self.bind(**changes)
                await self.assert_refused({'emoji': '👍'})
        self.bind()

    async def test_named_profile_can_set_and_remove_tapbacks(self):
        self.profile.return_value = 'work'
        self.source.profile = 'work'
        self.bind(profile='work')
        self.assertEqual(json.loads(await self.invoke({'emoji': '👍'})), {'success': True})
        self.assertEqual(json.loads(await self.invoke({'remove': True})), {'success': True})
        self.react.assert_awaited_once_with(chat_id='chat-A', message_id='msg-A', emoji='👍')
        self.unreact.assert_awaited_once_with(chat_id='chat-A', message_id='msg-A')

    async def test_named_profile_rejects_conflicting_routes(self):
        self.profile.return_value = 'work'
        for session, source in (('default', 'work'), ('work', 'default'), ('other', 'other')):
            self.bind(profile=session)
            self.source.profile = source
            await self.assert_refused({'emoji': '👍'})
            await self.assert_refused({'remove': True})

    async def test_no_process_environment_fallback(self):
        session_context.reset_session_vars()
        with patch.dict(os.environ, HERMES_SESSION_PLATFORM='photon', HERMES_SESSION_CHAT_TYPE='dm',
                        HERMES_SESSION_CHAT_ID='chat-A', HERMES_SESSION_MESSAGE_ID='msg-A'):
            await self.assert_refused({'emoji': '👍'})

    async def test_only_emoji_or_remove_no_destination_overrides(self):
        for key in ('chat_id', 'message_id', 'platform', 'profile', 'recipient'):
            for args in ({'emoji': '👍', key: 'override'}, {'remove': True, key: 'override'}):
                with self.subTest(args=args):
                    await self.assert_refused(args)
        for args in ({}, None, [], {'emoji': ['👍']}, {'emoji': ''}, {'emoji': ' '}, {'emoji': '👍 '},
                     {'emoji': '\ufe0f'}, {'emoji': '\u200d'}, {'emoji': '👍\u200d'},
                     {'emoji': 'thanks'}, {'emoji': 'ok'}, {'emoji': '👍👎'},
                     {'emoji': '❤️❤️'}, {'emoji': 1}, {'emoji': None}, {'remove': False}, {'remove': 1},
                     {'remove': 'true'}, {'remove': None}, {'remove': []},
                     {'emoji': '👍', 'remove': True}, {'emoji': '👀', 'remove': True},
                     {'emoji': '👍', 'remove': False}, {'target': 'initial'},
                     {'emoji': '👍', 'remove': True, 'target': 'initial'}):
            with self.subTest(args=args):
                await self.assert_refused(args)

    async def test_malformed_target_never_falls_back_to_opener(self):
        for target in (None, False, 1, [], {}, '', '  ', ' initial', 'initial ', 'override'):
            with self.subTest(target=target):
                await self.assert_refused({'emoji': '👍', 'target': target})
                await self.assert_refused({'remove': True, 'target': target})

    async def test_emoji_contract_accepts_single_emoji(self):
        for emoji in ('❤️', '👍', '👎', '😂', '‼️', '❓', '👀', '👍🏽', '👩🏽‍💻', '🇯🇵', '1️⃣'):
            with self.subTest(emoji=emoji):
                self.assertEqual(json.loads(await self.invoke({'emoji': emoji})), {'success': True})
                self.react.assert_awaited_once_with(chat_id='chat-A', message_id='msg-A', emoji=emoji)
                self.unreact.assert_not_called()
                self.react.reset_mock()

    async def test_grant_required(self):
        self.grant.return_value = False
        await self.assert_refused({'emoji': '👍'})
        await self.assert_refused({'remove': True})

    async def test_expired_or_redirected_turn(self):
        self.event.internal = True
        await self.assert_refused({'emoji': '👍'})
        await self.assert_refused({'remove': True})
        self.event.internal = False
        self.event.reply_anchor_override = 'other'
        await self.assert_refused({'emoji': '👍'})
        await self.assert_refused({'remove': True})
        self.event.reply_anchor_override = None
        self.turn.clear()
        await self.assert_refused({'emoji': '👍'})
        await self.assert_refused({'remove': True})

    async def test_queued_turn_uses_its_own_id(self):
        source = SessionSource(Platform('photon'), 'chat-A', message_id='msg-B')
        follow_up = MessageEvent(text='next', source=source, message_id='msg-B')
        with session_context.scoped_turn_actor(follow_up, self.turn):
            self.assertEqual(json.loads(await self.invoke({'emoji': '😂'})), {'success': True})
            self.assertEqual(json.loads(await self.invoke({'remove': True})), {'success': True})
        self.unreact.assert_awaited_once_with(chat_id='chat-A', message_id='msg-B')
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
        await self.assert_refused({'remove': True})
        self.adapter.is_connected = True
        self.runner._gateway_loop = None
        await self.assert_refused({'emoji': '👍'})
        await self.assert_refused({'remove': True})
        self.live.return_value = (None, None)
        await self.assert_refused({'emoji': '👍'})
        await self.assert_refused({'remove': True})

    async def test_adapter_failure_returns_only_error(self):
        for outcome in ({'success': False, 'error': 'private'}, None, {}, RuntimeError('private')):
            self.react.side_effect = [outcome]
            result = json.loads(await self.invoke({'emoji': '❓'}))
            self.assertEqual(set(result), {'error'})
            self.assertNotIn('private', result['error'])
            self.react.assert_awaited_once()
            self.react.reset_mock()

    async def test_removal_failure_returns_only_error(self):
        for outcome in ({'success': False, 'error': 'private'}, {'success': 1}, None, {},
                        RuntimeError('private')):
            with self.subTest(outcome=outcome):
                self.unreact.side_effect = [outcome]
                result = json.loads(await self.invoke({'remove': True}))
                self.assertEqual(set(result), {'error'})
                self.assertNotIn('private', result['error'])
                self.unreact.assert_awaited_once()
                self.react.assert_not_called()
                self.unreact.reset_mock()

    async def test_removal_without_adapter_method_is_refused(self):
        del self.adapter.remove_reaction
        await self.assert_refused({'remove': True})

    def test_dm_guidance_only_renders_on_photon(self):
        from hermes_cli.plugins import PluginContext, PluginManager, PluginManifest

        manager = PluginManager()
        manifest = PluginManifest(name='photon-messaging', key='photon-messaging', source='user')
        ctx = PluginContext(manifest, manager)
        with patch.object(ctx, 'register_tool'):
            self.plugin.register(ctx)

        sections = manager.render_system_prompt_sections({'platform': 'photon'})
        self.assertEqual([section.id for section in sections], ['photon-messaging.dm'])
        prompt = sections[0].content
        self.assertIn('Photon DMs', prompt)
        self.assertIn('Fulfill pending requests', prompt)
        self.assertIn('photon_react alone when acknowledgment suffices', prompt)
        self.assertIn('photon_reply when asked for a native reply', prompt)
        self.assertIn('distinct topics on their respective messages', prompt)
        self.assertIn('normal text for one topic, even across messages', prompt)
        self.assertNotIn('[SILENT]', prompt)
        self.assertNotIn('message_id', prompt)
        self.assertEqual(manager.render_system_prompt_sections({'platform': 'discord'}), [])
        self.assertEqual(manager.render_system_prompt_sections({}), [])

    def test_tool_descriptions_keep_operational_safeguards(self):
        for tool in self.tools.values():
            self.assertEqual(tool['description'], tool['schema']['description'])
            self.assertNotIn('topic', tool['description'].lower())

        react = self.tool['description']
        self.assertIn('uncertain delivery, reply in text', react)
        self.assertIn('nothing left to address, return only [SILENT]', react)
        target = self.tool['schema']['parameters']['properties']['target']['description']
        self.assertIn('exact message_id', target)

        reply = self.tools['photon_reply']['description']
        self.assertIn("target='initial'", reply)
        self.assertIn('exact message_id', reply)
        self.assertIn('Never retry or repeat', reply)
        self.assertIn('delivery is uncertain', reply)
        self.assertIn("result's next", reply)

    def test_registration(self):
        self.assertEqual(self.tool['name'], 'photon_react')
        self.assertEqual(self.tool['toolset'], 'photon_react')
        self.assertEqual(tuple(self.tool['default_platforms']), ('photon',))
        self.assertTrue(self.tool['is_async'])
        schema = self.tool['schema']
        self.assertEqual(schema['name'], 'photon_react')
        self.assertIn('[SILENT]', schema['description'])
        self.assertNotIn('default profile', schema['description'])
        parameters = schema['parameters']
        self.assertEqual(parameters['type'], 'object')
        self.assertEqual(parameters['minProperties'], 1)
        self.assertEqual(parameters['maxProperties'], 2)
        self.assertNotIn('target', parameters.get('required', []))
        self.assertFalse(parameters['additionalProperties'])
        properties = parameters['properties']
        self.assertEqual(set(properties), {'emoji', 'remove', 'target'})
        self.assertEqual(properties['target']['type'], 'string')
        self.assertEqual(properties['target']['minLength'], 1)
        self.assertEqual(properties['emoji']['type'], 'string')
        self.assertNotIn('enum', properties['emoji'])
        self.assertEqual(properties['remove']['type'], 'boolean')
        self.assertEqual(properties['remove']['enum'], [True])