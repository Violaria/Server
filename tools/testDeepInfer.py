"""Run with python3 tools/testDeepInfer.py. No accelerator, weights or account needed."""

from http.client import HTTPConnection
from http.server import HTTPServer
from threading import Thread
from types import SimpleNamespace
from unittest import TestCase, main
from unittest.mock import Mock
import json

from deepInfer import Bridge, handler


class TextEngine(TestCase):
    def setUp(self):
        self.engine = Mock()
        self.tokenizer = self.engine.get_tokenizer.return_value
        self.tokenizer.apply_chat_template.return_value = [10, 11, 12]
        self.tokenizer.decode.return_value = 'test'
        self.tokenizer.eos_token_id = 2
        self.engine.generate.return_value = [[SimpleNamespace(token_id=1), SimpleNamespace(token_id=2)]]
        bridge = Bridge(self.engine, dict, 'local', 12, 10)
        self.server = HTTPServer(('127.0.0.1', 0), handler(bridge, b'fixture'))
        thread = Thread(target=self.server.serve_forever, args=(0.01,))
        thread.start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(self.server.shutdown)
        self.payload = dict(model='local', messages=[dict(role='user', content='input')], max_tokens=4)

    def request(self, data=None, key='fixture', status=200):
        c = HTTPConnection(*self.server.server_address, timeout=3)
        headers = {'Authorization': 'Bearer ' + key, 'Content-Type': 'application/json'}
        try:
            if data is None:
                c.request('GET', '/v1/models', headers=headers)
            else:
                c.request('POST', '/v1/chat/completions', json.dumps(data), headers)
            res = c.getresponse()
            self.assertEqual(res.status, status)
            return json.loads(res.read())
        finally:
            c.close()

    def testAccessAndFixedModel(self):
        self.request(key='wrong', status=401)
        self.request(self.payload, key='wrong', status=401)
        self.assertEqual(self.request()['data'][0]['id'], 'local')
        self.request(dict(self.payload, model='other'), status=400)
        self.engine.generate.assert_not_called()

    def testCountsAndPrompt(self):
        result = self.request(dict(self.payload, temperature=0, seed=42, stream=False, tools=[]))
        self.engine.generate.assert_called_once_with(
            prompt_token_ids=[[10, 11, 12]],
            sampling_params=dict(max_tokens=4, temperature=0, seq_seed=42),
            use_tqdm=False,
        )
        self.assertEqual(self.tokenizer.apply_chat_template.call_args.kwargs['thinking_mode'], 'chat')
        self.assertEqual(result['usage'], dict(prompt_tokens=3, completion_tokens=2, total_tokens=5))
        self.assertEqual(result['choices'][0]['message']['content'], 'test')
        self.assertEqual(result['choices'][0]['finish_reason'], 'stop')

    def testLimitsBeforeGeneration(self):
        for extra in [
            dict(max_tokens=0),
            dict(max_tokens=True),
            dict(max_tokens=10),
            dict(max_tokens=12),
            dict(stream=True),
            dict(tools=[{}]),
            dict(messages=[]),
            dict(messages=[dict(role='tool', content='x')]),
            dict(seed=-1),
            dict(top_p=0),
            dict(top_k=0),
            dict(top_k=2**31),
            dict(temperature=float('inf')),
            dict(adapter='other'),
        ]:
            self.request(dict(self.payload, **extra), status=400)
        self.engine.generate.assert_not_called()

    def testFailureDoesNotExposeInputs(self):
        self.engine.generate.side_effect = RuntimeError('private')
        self.assertNotIn('private', str(self.request(self.payload, status=500)))


if __name__ == '__main__':
    main()
