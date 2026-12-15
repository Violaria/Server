#!/usr/bin/env python3
"""Loopback text endpoint for DeepInfer's offline LLM. Run in the inference environment."""

import argparse
from hmac import compare_digest
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import math
import os
from pathlib import Path
import time
from uuid import uuid4


class Invalid(ValueError):
    pass


def check(valid):
    if not valid:
        raise Invalid()


class Bridge:
    """One preloaded model. HTTPServer serializes calls into its engine."""

    def __init__(self, engine, sampling, alias, context, limit):
        self.engine = engine
        self.tokenizer = engine.get_tokenizer()
        self.sampling = sampling
        self.alias = alias
        self.context = context
        self.limit = limit

    def complete(self, body):
        check(isinstance(body, dict))
        check(
            body.keys()
            <= {'messages', 'model', 'tools', 'max_tokens', 'temperature', 'top_k', 'top_p', 'seed', 'stream'}
        )
        check(body.get('model') == self.alias and body.get('stream', False) is False and body.get('tools', []) == [])
        messages = body.get('messages')
        check(isinstance(messages, list) and 1 <= len(messages) <= 1024)
        for m in messages:
            check(isinstance(m, dict) and m.keys() == {'role', 'content'})
            check(m['role'] in ('system', 'user', 'assistant') and isinstance(m['content'], str))
        budget = body.get('max_tokens')
        check(type(budget) is int and 0 < budget <= self.limit)
        params = {'max_tokens': budget}
        for name in ('temperature', 'top_p', 'top_k', 'seed'):
            if name not in body:
                continue
            x = body[name]
            check(type(x) in (int, float) and abs(x) < 2**64 and math.isfinite(x))
            if name == 'temperature':
                check(x >= 0)
            elif name == 'top_p':
                check(0 < x <= 1)
            elif name == 'top_k':
                check(type(x) is int and (x == -1 or 0 < x < 2**31))
            else:
                check(type(x) is int and x >= 0)
            params['seq_seed' if name == 'seed' else name] = x
        tokens = self.tokenizer.apply_chat_template(
            messages,
            tokenize=True,
            add_generation_prompt=True,
            thinking_mode='chat',
            enable_thinking=False,
            return_dict=False,
        )
        if hasattr(tokens, 'keys'):
            tokens = tokens['input_ids']
        check(len(tokens) > 0 and len(tokens) + budget <= self.context)
        (result,) = self.engine.generate(
            prompt_token_ids=[tokens], sampling_params=self.sampling(**params), use_tqdm=False
        )
        output = [item.token_id for item in result]
        if not output or len(output) > budget:
            raise RuntimeError('Unexpected sequence length')
        text = self.tokenizer.decode(output, skip_special_tokens=True)
        reason = 'length' if len(output) == budget and output[-1] != self.tokenizer.eos_token_id else 'stop'
        return dict(
            id='chatcmpl-' + uuid4().hex,
            object='chat.completion',
            model=self.alias,
            created=int(time.time()),
            choices=[dict(index=0, finish_reason=reason, message=dict(role='assistant', content=text))],
            usage=dict(
                prompt_tokens=len(tokens), completion_tokens=len(output), total_tokens=len(tokens) + len(output)
            ),
        )


def handler(bridge, key):
    expected = b'Bearer ' + key

    class Handler(BaseHTTPRequestHandler):
        timeout = 15

        def log_message(self, *args):
            # Neither request data nor credential material belongs in diagnostics.
            pass

        def respond(self, code, body):
            data = json.dumps(body, allow_nan=False).encode()
            self.send_response(code)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(data)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self.wfile.write(data)

        def authorized(self):
            values = self.headers.get_all('Authorization', [])
            if len(values) == 1 and compare_digest(values[0].encode('latin1'), expected):
                return True
            self.respond(401, {'error': 'Unauthorized'})
            return False

        def do_GET(self):
            if not self.authorized():
                return
            if self.path != '/v1/models':
                return self.respond(404, {'error': 'Unknown path'})
            self.respond(
                200, {'object': 'list', 'data': [{'id': bridge.alias, 'object': 'model', 'owned_by': 'local'}]}
            )

        def do_POST(self):
            if not self.authorized():
                return
            if self.path != '/v1/chat/completions':
                return self.respond(404, {'error': 'Unknown path'})
            try:
                check(
                    not self.headers.get_all('Transfer-Encoding')
                    and len(self.headers.get_all('Content-Length', [])) == 1
                )
                check(self.headers.get_content_type() == 'application/json')
                length = int(self.headers['Content-Length'])
                check(0 < length <= 4 * 1024 * 1024)
                raw = self.rfile.read(length)
                check(len(raw) == length)
                body = json.loads(raw.decode('utf-8'))
            except (ValueError, RecursionError):
                return self.respond(400, {'error': 'Invalid JSON request'})
            try:
                result = bridge.complete(body)
            except Invalid:
                return self.respond(400, {'error': 'Expected bounded text chat for the configured model'})
            except Exception:
                return self.respond(500, {'error': 'Local inference failed'})
            self.respond(200, result)

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--model', type=Path, required=True, help='Local checkpoint directory')
    parser.add_argument('--alias', required=True, help='Public model identifier for discovery and generation')
    parser.add_argument('--key-file', required=True, type=Path)
    parser.add_argument('--port', type=int, default=8081)
    parser.add_argument('--context', type=int, default=32768)
    parser.add_argument('--max-output', type=int, default=4096)
    parser.add_argument('--devices', type=int, default=1, help='Context and expert parallel size for one local engine')
    args = parser.parse_args()
    key = args.key_file.read_bytes().strip()
    if not key or not all(33 <= b <= 126 for b in key):
        parser.error('Expected a nonempty ASCII token')
    if (
        not args.model.is_dir()
        or not args.alias.strip()
        or args.devices < 1
        or not 0 < args.max_output < args.context < 2**31
    ):
        parser.error('Check local directory, model alias, devices and token limits')
    # Load the SDK only in the inference process. Use a trusted local checkpoint.
    os.environ['HF_HUB_OFFLINE'] = '1'
    os.environ.setdefault('RANK', '0')
    os.environ.setdefault('WORLD_SIZE', '1')
    from deepinfer.entrypoints.llm import LLM
    from deepinfer.sampling_params import SamplingParams

    engine = LLM(
        model=str(args.model.resolve()),
        decode_sequence=False,
        trust_remote_code=False,
        expert_parallel_size=args.devices,
        context_parallel_size=args.devices,
        data_parallel_size=1,
        max_model_len=args.context,
        max_num_seqs=1,
        chunked_prefill=True,
    )
    try:
        bridge = Bridge(engine, SamplingParams, args.alias, args.context, args.max_output)
        with HTTPServer(('127.0.0.1', args.port), handler(bridge, key)) as server:
            server.serve_forever()
    finally:
        engine.close()


if __name__ == '__main__':
    main()
