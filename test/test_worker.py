from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qs

from gdotest.TestUtil import GDOTestCase
from gdo.sink.SinkWorker import SinkWorker


async def direct_call(func, *args):
    return func(*args)


class SinkWorkerTest(GDOTestCase):
    @patch('gdo.sink.SinkWorker.asyncio.to_thread', side_effect=direct_call)
    async def test_empty(self, _thread):
        handler = AsyncMock()
        worker = SinkWorker('https://hub.example', 'worker-secret', ['explain'], handler)
        with patch.object(worker, '_post', return_value=None) as post:
            self.assertFalse(await worker.run_once())
        post.assert_called_once_with('/hub.free.json', {'actions': 'explain'})
        handler.assert_not_awaited()

    @patch('gdo.sink.SinkWorker.asyncio.to_thread', side_effect=direct_call)
    async def test_claim_and_complete(self, _thread):
        handler = AsyncMock(return_value={'text': 'example'})
        worker = SinkWorker('https://hub.example', 'worker-secret', ['explain'], handler)
        with patch.object(worker, '_post', side_effect=[{'job': 'j1'}, {'ok': True}]) as post:
            self.assertTrue(await worker.run_once())
        self.assertEqual(post.call_args_list[1].args, ('/hub.done.json', {'job': 'j1', 'result': {'text': 'example'}}))
        handler.assert_awaited_once_with({'job': 'j1'})

    @patch('gdo.sink.SinkWorker.asyncio.to_thread', side_effect=direct_call)
    async def test_reject_invalid_assignment(self, _thread):
        handler = AsyncMock()
        worker = SinkWorker('https://hub.example', 'worker-secret', ['explain'], handler)
        with patch.object(worker, '_post', return_value={}):
            with self.assertRaises(ValueError):
                await worker.run_once()
        handler.assert_not_awaited()

    async def test_https_required(self):
        with self.assertRaises(ValueError):
            SinkWorker('http://hub.example', 'secret', [], AsyncMock())

    async def test_form_post_uses_bearer(self):
        worker = SinkWorker('https://hub.example', 'worker-secret', ['explain'], AsyncMock())
        with patch('gdo.sink.SinkWorker.build_opener') as factory:
            response = factory.return_value.open.return_value.__enter__.return_value
            response.status = 204
            self.assertIsNone(worker._post('/hub.done.json', {'job': 'j1', 'result': {'text': 'hi'}}))
            request = factory.return_value.open.call_args.args[0]
        self.assertEqual('Bearer worker-secret', request.get_header('Authorization'))
        self.assertEqual({'job': ['j1'], 'result': ['{"text": "hi"}']},
                         parse_qs(request.data.decode()))
