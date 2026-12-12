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
    'Hover': 'textDocument/hover',
    'Definition': 'textDocument/definition',
    'DocumentSymbols': 'textDocument/documentSymbol',
}
CAPABILITY = json.loads(Path(__file__).with_name('capability.json').read_text())


def read_config(path):
    path = Path(path)
    if path.stat().st_size > 16384:
        raise ValueError('Configuration exceeds its limit')
    data = json.loads(path.read_text())
    if set(data) != {'Program', 'Sha256', 'Arguments', 'Extensions', 'TimeoutSeconds'}:
        raise ValueError('Invalid language server configuration')
    if (
        not Path(data['Program']).is_absolute()
        or not re.fullmatch(r'[0-9a-f]{64}', data['Sha256'])
        or not isinstance(data['Arguments'], list)
        or len(data['Arguments']) > 32
        or any(not isinstance(arg, str) or len(arg) > 4096 or '\0' in arg for arg in data['Arguments'])
        or not isinstance(data['Extensions'], dict)
        or not 1 <= len(data['Extensions']) <= 32
        or any(
            not re.fullmatch(r'\.[A-Za-z0-9]{1,16}', suffix)
            or not isinstance(language, str)
            or not re.fullmatch(r'[a-zA-Z0-9_-]{1,48}', language)
            for suffix, language in data['Extensions'].items()
        )
        or type(data['TimeoutSeconds']) is not int
        or not 1 <= data['TimeoutSeconds'] <= 20
    ):
        raise ValueError('Invalid language server configuration')
    return data


def verify_program(config):
    with os.fdopen(os.open(config['Program'], os.O_RDONLY | os.O_NONBLOCK), 'rb') as source:
        metadata = os.fstat(source.fileno())
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_size > 128 * 1024 * 1024:
            raise ValueError('Language server program has invalid type or size')
        digest = hashlib.file_digest(source, 'sha256').hexdigest()
    if digest != config['Sha256']:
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
    meta = payload['Context']
    if 'Workspace' not in meta or not Path(meta['Workspace']).is_absolute():
        raise ValueError('A sandboxed workspace is required')
    root = Path(meta['Workspace']).resolve(strict=True)
    arguments = payload['Input']
    document, text = read_document(root, arguments['Path'])
    language = config['Extensions'].get(document.suffix)
    if language is None:
        raise ValueError('No configured language for the document')
    method = METHODS[arguments['Kind']]
    verify_program(config)
    deadline = time.monotonic() + config['TimeoutSeconds']
    with subprocess.Popen(
        [config['Program'], *config['Arguments']],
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
            if arguments['Kind'] != 'DocumentSymbols':
                params['position'] = {'line': arguments['Line'], 'character': arguments['Character']}
            result = wire.request(method, params)
            wire.notify('textDocument/didClose', {'textDocument': document_id})
            wire.request('shutdown')
            wire.notify('exit')
            process.wait(timeout=max(0.001, deadline - time.monotonic()))
        finally:
            if process.poll() is None:
                process.kill()
        if arguments['Kind'] == 'Definition':
            result = scoped_result(result, root)
    return {'Path': arguments['Path'], 'Kind': arguments['Kind'], 'Result': result}


def serve(config):
    while line := sys.stdin.buffer.readline(MAX_REQUEST + 1):
        if len(line) > MAX_REQUEST or not line.endswith(b'\n'):
            return
        request = json.loads(line)
        if request.get('ProtocolVersion') != '1.0':
            return
        method = request.get('Method')
        if method == 'Hello':
            result = {'ProtocolVersion': '1.0'}
        elif method == 'Describe':
            result = {'Capabilities': [CAPABILITY]}
        elif method == 'Invoke' and request['Params']['Capability'] == CAPABILITY['Id']:
            result = observe(config, request['Params'])
        else:
            return
        reply = json.dumps({'ProtocolVersion': '1.0', 'Id': request['Id'], 'Result': result}, ensure_ascii=False)
        if len(reply.encode()) > MAX_REQUEST:
            return
        print(reply, flush=True)


if __name__ == '__main__':
    try:
        serve(read_config(sys.argv[1]))
    except (OSError, ValueError, TypeError, KeyError, AttributeError, subprocess.TimeoutExpired):
        print('Configured language observation failed.', file=sys.stderr)
        sys.exit(1)
