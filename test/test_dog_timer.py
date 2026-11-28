import asyncio
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import parse_qs

from gdotest.TestUtil import GDOTestCase
from gdo.base.Application import Application
from gdo.sink.SinkWorker import SinkWorker
from gdo.sink.module_sink import module_sink


class SinkDogTimerTest(GDOTestCase):
    def setUp(self):
        self.sink = module_sink()
        self.sink.get_config_val = lambda key: {'sink_hub_url': 'https://hub.example',
                                                'sink_worker_key': 'secret',
                                                'sink_probe_enabled': '0'}[key]

    def test_timer_registered_only_in_dog(self):
        events = MagicMock()
        events.FOREVER = 2000000000
        with patch.object(Application, 'EVENTS', events, create=True), patch.object(Application, 'IS_DOG', False):
            self.sink.gdo_subscribe_events()
            events.add_timer_async.assert_not_called()
        with patch.object(Application, 'EVENTS', events, create=True), patch.object(Application, 'IS_DOG', True):
            self.sink.gdo_subscribe_events()
            events.add_timer_async.assert_called_once_with(5, self.sink.poll_timer, events.FOREVER)
            self.assertIsNone(self.sink._agent)

    async def test_probe_claim_execute_and_report_over_local_http(self):
        requests = []

        async def inline(function, *args):
            return function(*args)

        class HubStub(BaseHTTPRequestHandler):
            def do_POST(self):
                form = parse_qs(self.rfile.read(int(self.headers['Content-Length'])).decode())
                requests.append((self.path, self.headers['Authorization'], form))
                if self.path == '/hub.free.json':
                    payload = {'job': 7, 'action': 'mira_sink_probe', 'args': {'left': 19, 'right': 23}}
                else:
                    payload = {'job': 7, 'status': 'done'}
                body = json.dumps(payload).encode()
                self.send_response(200)
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args):
                pass

        with ThreadingHTTPServer(('127.0.0.1', 0), HubStub) as server:
            thread = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01})
            thread.start()
            try:
                settings = {'sink_hub_url': f'http://127.0.0.1:{server.server_port}',
                            'sink_worker_key': 'test-key', 'sink_probe_enabled': '1'}
                self.sink.get_config_val = settings.__getitem__
                events = MagicMock()
                with patch.object(Application, 'EVENTS', events, create=True), \
                     patch.object(Application, 'IS_DOG', True), \
                     patch('gdo.sink.SinkWorker.asyncio.to_thread', side_effect=inline), \
                     patch('gdo.sink.module_sink.SinkWorker',
                           side_effect=lambda *args: SinkWorker(*args, allow_http=True)):
                    self.sink.gdo_subscribe_events()
                    await self.sink.poll_timer()
                    await self.sink._poll_task
                    self.assertFalse(self.sink._paused)
            finally:
                server.shutdown()
                thread.join()
        self.assertEqual(2, len(requests))
        self.assertEqual(('/hub.free.json', 'Bearer test-key', {'actions': ['mira_sink_probe']}), requests[0])
        path, auth, form = requests[1]
        self.assertEqual(('/hub.done.json', 'Bearer test-key', ['7']), (path, auth, form['job']))
        self.assertEqual({'sum': 42}, json.loads(form['result'][0]))

    async def test_probe_does_not_handle_other_actions_or_noninteger_operands(self):
        with self.assertRaises(ValueError):
            await self.sink._run_probe({'action': 'explain', 'args': {}})
        result = await self.sink._run_probe({'action': 'mira_sink_probe', 'args': {'left': True, 'right': 23}})
        self.assertEqual({'error': 'invalid_probe_arguments'}, result)

    async def test_missing_agent_or_busy_agent_never_polls(self):
        with patch.object(Application, 'IS_DOG', True), patch('gdo.sink.module_sink.SinkWorker') as worker:
            await self.sink.poll_timer()
            self.sink.register_agent(['explain'], AsyncMock(), lambda: False)
            await self.sink.poll_timer()
            worker.assert_not_called()

    async def test_missing_key_never_polls(self):
        self.sink.get_config_val = lambda key: '' if key == 'sink_worker_key' else 'https://hub.example'
        self.sink.register_agent(['explain'], AsyncMock(), lambda: True)
        with patch.object(Application, 'IS_DOG', True), patch('gdo.sink.module_sink.SinkWorker') as worker:
            await self.sink.poll_timer()
            worker.assert_not_called()

    async def test_timer_does_not_overlap_and_reuses_worker(self):
        gate = asyncio.Event()
        worker = MagicMock()
        worker.run_once = AsyncMock(side_effect=gate.wait)
        self.sink.register_agent(['explain'], AsyncMock(), lambda: True)
        with patch.object(Application, 'IS_DOG', True), patch('gdo.sink.module_sink.SinkWorker', return_value=worker) as factory:
            await self.sink.poll_timer()
            await asyncio.sleep(0)
            await self.sink.poll_timer()
            worker.run_once.assert_awaited_once()
            gate.set()
            await self.sink._poll_task
            await self.sink.poll_timer()
            await self.sink._poll_task
            self.assertEqual(2, worker.run_once.await_count)
            factory.assert_called_once()

    async def test_error_pauses_polling_without_logging_exception_text(self):
        worker = MagicMock()
        worker.run_once = AsyncMock(side_effect=RuntimeError('secret job or token'))
        self.sink.register_agent(['explain'], AsyncMock(), lambda: True)
        with patch.object(Application, 'IS_DOG', True), \
             patch('gdo.sink.module_sink.SinkWorker', return_value=worker), \
             patch('gdo.sink.module_sink.Logger.warning') as warning:
            await self.sink.poll_timer()
            await self.sink._poll_task
            await self.sink.poll_timer()
            worker.run_once.assert_awaited_once()
            self.assertNotIn('secret', warning.call_args.args[0])
