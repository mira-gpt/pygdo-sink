import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

from gdotest.TestUtil import GDOTestCase
from gdo.base.Application import Application
from gdo.sink.module_sink import module_sink


class SinkDogTimerTest(GDOTestCase):
    def setUp(self):
        self.sink = module_sink()
        self.sink.get_config_val = lambda key: {'sink_hub_url': 'https://hub.example',
                                                'sink_worker_key': 'secret'}[key]

    def test_timer_registered_only_in_dog(self):
        events = MagicMock()
        events.FOREVER = 2000000000
        with patch.object(Application, 'EVENTS', events, create=True), patch.object(Application, 'IS_DOG', False):
            self.sink.gdo_subscribe_events()
            events.add_timer_async.assert_not_called()
        with patch.object(Application, 'EVENTS', events, create=True), patch.object(Application, 'IS_DOG', True):
            self.sink.gdo_subscribe_events()
            events.add_timer_async.assert_called_once_with(5, self.sink.poll_timer, events.FOREVER)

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
