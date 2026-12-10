#!/usr/bin/env python3
"""Scoped, short-lived Language Server Protocol observations."""

from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import selectors
import stat
import subprocess
import sys
import time
from urllib.parse import unquote, urlsplit

MAX_HEADER = 4096
MAX_FRAME = 524288
MAX_DOCUMENT = 98304
MAX_REQUEST = 1048576
METHODS = {
    'hover': 'textDocument/hover',
    'definition': 'textDocument/definition',
    'documentSymbols': 'textDocument/documentSymbol',
}
CAPABILITY = json.loads(Path(__file__).with_name('capability.json').read_text())


def read_config(path):
    path = Path(path)
    if path.stat().st_size > 16384:
        raise ValueError('Configuration exceeds its limit')
    data = json.loads(path.read_text())
    if set(data) != {'program', 'sha256', 'arguments', 'extensions', 'timeoutSeconds'}:
        raise ValueError('Invalid language server configuration')
    if (
        not Path(data['program']).is_absolute()
        or not re.fullmatch(r'[0-9a-f]{64}', data['sha256'])
        or not isinstance(data['arguments'], list)
        or len(data['arguments']) > 32
        or any(not isinstance(arg, str) or len(arg) > 4096 or '\0' in arg for arg in data['arguments'])
        or not isinstance(data['extensions'], dict)
        or not 1 <= len(data['extensions']) <= 32
        or any(
            not re.fullmatch(r'\.[A-Za-z0-9]{1,16}', suffix)
            or not isinstance(language, str)
            or not re.fullmatch(r'[a-zA-Z0-9_-]{1,48}', language)
            for suffix, language in data['extensions'].items()
        )
        or type(data['timeoutSeconds']) is not int
        or not 1 <= data['timeoutSeconds'] <= 20
    ):
        raise ValueError('Invalid language server configuration')
    return data


def verify_program(config):
    with os.fdopen(os.open(config['program'], os.O_RDONLY | os.O_NONBLOCK), 'rb') as source:
        metadata = os.fstat(source.fileno())
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_size > 128 * 1024 * 1024:
            raise ValueError('Language server program has invalid type or size')
        digest = hashlib.file_digest(source, 'sha256').hexdigest()
    if digest != config['sha256']:
        raise ValueError('The language server executable changed')


class Transport:
    def __init__(self, process, deadline):
        self.process = process
        self.deadline = deadline
        self.buffer = bytearray()
        self.request_id = 0
        os.set_blocking(process.stdin.fileno(), False)
        os.set_blocking(process.stdout.fileno(), False)

    def ready(self, file, mode):
        with selectors.DefaultSelector() as selector:
            selector.register(file, mode)
            remaining = self.deadline - time.monotonic()
            if remaining <= 0 or not selector.select(remaining):
                raise TimeoutError('Language server deadline passed')

    def send(self, message):
        encoded = json.dumps({'jsonrpc': '2.0', **message}, ensure_ascii=False).encode()
        if len(encoded) > MAX_FRAME:
            raise ValueError('Language service request exceeds its limit')
        pending = memoryview(f'Content-Length: {len(encoded)}\r\n\r\n'.encode('ascii') + encoded)
        while pending:
            self.ready(self.process.stdin, selectors.EVENT_WRITE)
            pending = pending[os.write(self.process.stdin.fileno(), pending) :]

    def read_more(self):
        self.ready(self.process.stdout, selectors.EVENT_READ)
        data = os.read(self.process.stdout.fileno(), 4096)
        if not data:
            raise ValueError('Language server disconnected')
        self.buffer.extend(data)

    def receive(self):
        while (end := self.buffer.find(b'\r\n\r\n')) < 0:
            if len(self.buffer) > MAX_HEADER:
                raise ValueError('Language server header exceeds its limit')
            self.read_more()
        if end > MAX_HEADER:
            raise ValueError('Language server header exceeds its limit')
        header = self.buffer[:end].decode('ascii')
        lengths = [
            value.strip()
            for key, value in (line.split(':', 1) for line in header.split('\r\n'))
            if key.lower() == 'content-length'
        ]
        if len(lengths) != 1 or not re.fullmatch(r'[0-9]{1,6}', lengths[0]):
            raise ValueError('Language server frame is malformed')
        length = int(lengths[0])
        if not 1 <= length <= MAX_FRAME:
            raise ValueError('Language server frame exceeds its limit')
        body = end + 4
        while len(self.buffer) < body + length:
            self.read_more()
        value = json.loads(self.buffer[body : body + length])
        del self.buffer[: body + length]
        if not isinstance(value, dict) or value.get('jsonrpc') != '2.0':
            raise ValueError('Language server response is malformed')
        return value

    def notify(self, method, params=None):
        self.send({'method': method, **({'params': params} if params is not None else {})})

    def request(self, method, params=None):
        self.request_id += 1
        self.send({'id': self.request_id, 'method': method, **({'params': params} if params is not None else {})})
        while True:
            reply = self.receive()
            if 'method' in reply:
                if 'id' in reply:
                    self.send({'id': reply['id'], 'error': {'code': -32601, 'message': 'Client request refused'}})
                continue
            if type(reply.get('id')) is not int or reply['id'] != self.request_id or 'result' not in reply:
                raise ValueError('Language server did not complete the request')
            return reply['result']


def read_document(root, requested):
    relative = Path(requested)
    if relative.is_absolute() or '..' in relative.parts or not relative.parts:
        raise ValueError('Expected a workspace-relative document')
    document = (root / relative).resolve(strict=True)
    if not document.is_relative_to(root):
        raise ValueError('The document is outside the workspace')
    parts = document.relative_to(root).parts
    if not parts:
        raise ValueError('Expected a regular document')
    with ExitStack() as handles:
        directory_flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY
        directory = os.open(root, directory_flags)
        handles.callback(os.close, directory)
        for part in parts[:-1]:
            directory = os.open(part, directory_flags, dir_fd=directory)
            handles.callback(os.close, directory)
        file = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
        with os.fdopen(file, 'rb') as source:
            if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
                raise ValueError('Expected a regular document')
            data = source.read(MAX_DOCUMENT + 1)
    if len(data) > MAX_DOCUMENT:
        raise ValueError('The document exceeds its byte limit')
    return document, data.decode('utf-8')


def scoped_result(result, root):
    # Definition locations outside the caller's mounted workspace must not
    # become actionable paths to files the caller has no grant to read.
    if not isinstance(result, list):
        items = [] if result is None else [result]
    else:
        items = result
    permitted = []
    for item in items:
        if not isinstance(item, dict):
            raise ValueError('Language server returned a malformed definition')
        uri = urlsplit(item.get('uri', item.get('targetUri', '')))
        if uri.scheme == 'file' and not uri.netloc and Path(unquote(uri.path)).resolve().is_relative_to(root):
            permitted.append(item)
    return permitted


def observe(config, payload):
    meta = payload['context']
    if 'workspace' not in meta or not Path(meta['workspace']).is_absolute():
        raise ValueError('A sandboxed workspace is required')
    root = Path(meta['workspace']).resolve(strict=True)
    arguments = payload['input']
    document, text = read_document(root, arguments['path'])
    language = config['extensions'].get(document.suffix)
    if language is None:
        raise ValueError('No configured language for the document')
    method = METHODS[arguments['kind']]
    verify_program(config)
    deadline = time.monotonic() + config['timeoutSeconds']
    with subprocess.Popen(
        [config['program'], *config['arguments']],
        cwd=root,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    ) as process:
        wire = Transport(process, deadline)
        try:
            capabilities = wire.request(
                'initialize',
                {
                    'processId': os.getpid(),
                    'rootUri': root.as_uri(),
                    'capabilities': {'general': {'positionEncodings': ['utf-16']}},
                },
            ).get('capabilities', {})
            if capabilities.get('positionEncoding', 'utf-16') != 'utf-16':
                raise ValueError('The language server selected another position encoding')
            wire.notify('initialized', {})
            document_id = {'uri': document.as_uri()}
            wire.notify(
                'textDocument/didOpen',
                {
                    'textDocument': {**document_id, 'languageId': language, 'version': 1, 'text': text},
                },
            )
            params = {'textDocument': document_id}
            if arguments['kind'] != 'documentSymbols':
                params['position'] = {'line': arguments['line'], 'character': arguments['character']}
            result = wire.request(method, params)
            wire.notify('textDocument/didClose', {'textDocument': document_id})
            wire.request('shutdown')
            wire.notify('exit')
            process.wait(timeout=max(0.001, deadline - time.monotonic()))
        finally:
            if process.poll() is None:
                process.kill()
        if arguments['kind'] == 'definition':
            result = scoped_result(result, root)
    return {'path': arguments['path'], 'kind': arguments['kind'], 'result': result}


def serve(config):
    while line := sys.stdin.buffer.readline(MAX_REQUEST + 1):
        if len(line) > MAX_REQUEST or not line.endswith(b'\n'):
            return
        request = json.loads(line)
        if request.get('protocolVersion') != '1.0':
            return
        method = request.get('method')
        if method == 'hello':
            result = {'protocolVersion': '1.0'}
        elif method == 'describe':
            result = {'capabilities': [CAPABILITY]}
        elif method == 'invoke' and request['params']['capability'] == CAPABILITY['id']:
            result = observe(config, request['params'])
        else:
            return
        reply = json.dumps({'protocolVersion': '1.0', 'id': request['id'], 'result': result}, ensure_ascii=False)
        if len(reply.encode()) > MAX_REQUEST:
            return
        print(reply, flush=True)


if __name__ == '__main__':
    try:
        serve(read_config(sys.argv[1]))
    except (OSError, ValueError, TypeError, KeyError, AttributeError, subprocess.TimeoutExpired):
        print('Configured language observation failed.', file=sys.stderr)
        sys.exit(1)
