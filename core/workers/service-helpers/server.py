#!/usr/bin/env python3
"""Explicit read-only helpers migrated from the operator's deployed tool sources.

No Letta service, source evaluation, ambient timezone or model-supplied endpoint.
Run as a pinned MCP stdio server: python3 -u server.py /absolute/config.json.
"""

from contextlib import ExitStack, contextmanager
from datetime import datetime
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import selectors
import stat
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import urllib.request
import urllib.parse
from zoneinfo import ZoneInfo


LIMIT = 1_048_576
VERSIONS = {'2024-11-05', '2025-03-26', '2025-06-18', '2025-11-25', '2026-07-28'}
MODERN = '2026-07-28'
DESCRIPTORS = {
    'getCurrentTime': {
        'name': 'getCurrentTime',
        'description': 'Read the current time in the explicitly configured timezone.',
        'inputSchema': {'type': 'object', 'properties': {}, 'additionalProperties': False},
        'outputSchema': {
            'type': 'object',
            'properties': {'time': {'type': 'string'}, 'timezone': {'type': 'string'}},
            'required': ['time', 'timezone'],
            'additionalProperties': False,
        },
    },
    'getServerStatus': {
        'name': 'getServerStatus',
        'description': 'Read configured GPU, memory, disk and load observations.',
        'inputSchema': {'type': 'object', 'properties': {}, 'additionalProperties': False},
        'outputSchema': {
            'type': 'object',
            'properties': {
                'observations': {
                    'type': 'array',
                    'maxItems': 8,
                    'items': {
                        'type': 'object',
                        'properties': {
                            'name': {'type': 'string'},
                            'status': {'type': 'string', 'enum': ['ok', 'unavailable']},
                            'output': {'type': 'string'},
                        },
                        'required': ['name', 'status', 'output'],
                        'additionalProperties': False,
                    },
                }
            },
            'required': ['observations'],
            'additionalProperties': False,
        },
    },
    'getRadioStatus': {
        'name': 'getRadioStatus',
        'description': "Read the configured station's online state, listeners and current/next song.",
        'inputSchema': {'type': 'object', 'properties': {}, 'additionalProperties': False},
        'outputSchema': {
            'type': 'object',
            'properties': {
                'online': {'type': ['boolean', 'null']},
                'listeners': {'type': ['integer', 'null'], 'minimum': 0},
                'nowPlaying': {'type': ['string', 'null']},
                'playlist': {'type': ['string', 'null']},
                'requested': {'type': ['boolean', 'null']},
                'nextSong': {'type': ['string', 'null']},
            },
            'required': ['online', 'listeners', 'nowPlaying', 'playlist', 'requested', 'nextSong'],
            'additionalProperties': False,
        },
    },
}

MAX_PROGRAM_BYTES = 64 * 1024 * 1024


class ResultUnknown(Exception):
    """The operation started but did not produce a usable success receipt."""


def validate_command(command):
    if (
        not isinstance(command, dict)
        or set(command) != {'program', 'sha256', 'arguments'}
        or not isinstance(command['program'], str)
        or not Path(command['program']).is_absolute()
        or not isinstance(command['sha256'], str)
        or not re.fullmatch(r'[0-9a-f]{64}', command['sha256'])
        or not isinstance(command['arguments'], list)
        or len(command['arguments']) > 32
        or any(not isinstance(value, str) or len(value) > 4096 or '\0' in value for value in command['arguments'])
    ):
        raise ValueError('Invalid pinned command')


def run(command, timeout, limit, extra=()):
    flags = os.O_RDONLY | os.O_NONBLOCK
    with os.fdopen(os.open(command['program'], flags), 'rb') as source:
        if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
            raise ValueError('Executable is not a regular file')
        content = source.read(MAX_PROGRAM_BYTES + 1)
    if len(content) > MAX_PROGRAM_BYTES or hashlib.sha256(content).hexdigest() != command['sha256']:
        raise ValueError('Executable changed')
    process = subprocess.Popen(
        [command['program'], *command['arguments'], *extra],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        stdin=subprocess.DEVNULL,
        env={'PATH': '/usr/bin:/bin', 'LANG': 'C.UTF-8'},
    )
    try:
        deadline = time.monotonic() + timeout
        output = bytearray()
        with selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ)
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not selector.select(remaining):
                    raise ResultUnknown()
                chunk = os.read(process.stdout.fileno(), 4096)
                if not chunk:
                    break
                output.extend(chunk)
                if len(output) > limit:
                    raise ResultUnknown()
        if process.wait(timeout=max(0.001, deadline - time.monotonic())) != 0:
            raise ResultUnknown()
        return output.decode('utf-8').strip()
    except (OSError, UnicodeError, subprocess.TimeoutExpired) as error:
        raise ResultUnknown() from error
    finally:
        if process.poll() is None:
            process.kill()
        process.wait()
        process.stdout.close()


OUTPUT_BYTES = 32768
MAX_TIMEOUT = 30
AUDIO_BYTES = 128 * 1024 * 1024
TOPIC = r'^[A-Za-z0-9_-]{1,64}$'
PHONE = r'^\+?[0-9]{1,20}$'


def text(maximum, pattern=None):
    field = {'type': 'string', 'minLength': 1, 'maxLength': maximum}
    if pattern is not None:
        field['pattern'] = pattern
    return field


def integer(minimum, maximum, default=None):
    field = {'type': 'integer', 'minimum': minimum, 'maximum': maximum}
    if default is not None:
        field['default'] = default
    return field


AUDIO_PATH = text(4096)
OPERATIONS = {
    'checkSteamFriends': (
        'Read recent Steam friend changes after the configured synchronization.',
        {
            'days': integer(1, 90, 7),
        },
        (),
    ),
    'querySms': (
        'Read recent messages from the configured SMS inbox after synchronization.',
        {
            'limit': integer(1, 100, 10),
            'number': text(21, PHONE),
        },
        (),
    ),
    'requestRadioSong': (
        'Request a song from the configured audio library for the selected station.',
        {
            'path': AUDIO_PATH,
        },
        ('path',),
    ),
    'sendSong': (
        'Deliver a song from the configured audio library to the approved destination.',
        {
            'path': AUDIO_PATH,
        },
        ('path',),
    ),
    'sendNtfy': (
        'Publish a notification to a configured topic.',
        {
            'message': text(4096),
            'title': text(256),
            'topic': text(64, TOPIC),
            'priority': integer(1, 5, 3),
            'tags': text(256, r'^[A-Za-z0-9_+,-]+$'),
        },
        ('message', 'topic'),
    ),
    'deleteSms': (
        'Clear processed messages on the configured modem, optionally including local junk.',
        {
            'deleteDbJunk': {'type': 'boolean', 'default': False},
        },
        (),
    ),
    'sendSms': (
        'Send a text message from the configured modem.',
        {
            'phoneNumber': text(21, PHONE),
            'message': text(4096),
        },
        ('phoneNumber', 'message'),
    ),
    'pduStatus': ('Read outlet status on the configured power distribution unit.', {}, ()),
    'acDefault': ('Apply a configured climate control preset.', {'command': text(64, TOPIC)}, ('command',)),
    'acControl': (
        'Set the mode, temperature and fan of the configured climate controller.',
        {
            'mode': {'type': 'string', 'enum': ['auto', 'cool', 'heat', 'dry', 'fan', 'off']},
            'temperature': integer(16, 32),
            'fan': {'type': 'string', 'enum': ['auto', 'low', 'medium', 'high']},
        },
        ('mode', 'temperature', 'fan'),
    ),
    'wakeLaptop': ('Wake the configured laptop.', {}, ()),
    'wakeMainComputer': ('Wake the configured main computer.', {}, ()),
    'getPublicIp': ('Read an IP observation from the configured service.', {}, ()),
}
READ_ONLY = frozenset({'pduStatus', 'getPublicIp'})
AUDIOS = frozenset({'requestRadioSong', 'sendSong'})


def descriptors(config):
    for name in config:
        description, fields, required = OPERATIONS[name]
        if name == 'acDefault':
            fields = {'command': {**fields['command'], 'enum': sorted(config[name]['presets'])}}
        if name == 'sendNtfy':
            fields = {**fields, 'topic': {**fields['topic'], 'enum': config[name]['topics']}}
        key = 'ip' if name == 'getPublicIp' else 'output'
        yield {
            'name': name,
            'description': description,
            'inputSchema': {
                'type': 'object',
                'properties': fields,
                'required': list(required),
                'additionalProperties': False,
            },
            'outputSchema': {
                'type': 'object',
                'properties': {key: {'type': 'string'}},
                'required': [key],
                'additionalProperties': False,
            },
        }


def decode(schema, supplied):
    fields = schema['properties']
    if not isinstance(supplied, dict) or supplied.keys() - fields.keys() or set(schema['required']) - supplied.keys():
        raise ValueError('Invalid tool arguments')
    result = {key: field['default'] for key, field in fields.items() if 'default' in field}
    for key, value in supplied.items():
        field = fields[key]
        kind = field['type']
        if kind == 'integer':
            valid = type(value) is int and field['minimum'] <= value <= field['maximum']
        elif kind == 'boolean':
            valid = type(value) is bool
        else:
            valid = isinstance(value, str) and '\0' not in value
            if valid and 'minLength' in field:
                valid = field['minLength'] <= len(value) <= field['maxLength']
            if valid and 'pattern' in field:
                valid = re.fullmatch(field['pattern'], value) is not None
        if not valid or ('enum' in field and value not in field['enum']):
            raise ValueError('Invalid tool argument')
        result[key] = value
    return result


def endpoint(value):
    if not isinstance(value, str) or any(ord(character) < 33 for character in value):
        raise ValueError('Invalid service endpoint')
    url = urllib.parse.urlsplit(value)
    if (
        url.scheme not in {'https', 'http'}
        or not url.hostname
        or url.username
        or url.password
        or url.query
        or url.fragment
    ):
        raise ValueError('Invalid service endpoint')
    return value


def validate_configuration(config):
    if not isinstance(config, dict) or not config or config.keys() - OPERATIONS.keys():
        raise ValueError('Unknown operator tool')
    for name, entry in config.items():
        if not isinstance(entry, dict):
            raise ValueError('Invalid operator tool configuration')
        timeout = entry.get('timeoutSeconds')
        if type(timeout) is not int or not 1 <= timeout <= MAX_TIMEOUT:
            raise ValueError('Invalid operator tool timeout')
        if name == 'getPublicIp':
            if set(entry) != {'endpoint', 'timeoutSeconds'}:
                raise ValueError('Invalid IP observer')
            endpoint(entry['endpoint'])
        elif name == 'sendNtfy':
            validate_notification(entry)
        elif name == 'acDefault':
            if (
                set(entry) != {'presets', 'timeoutSeconds'}
                or not isinstance(entry['presets'], dict)
                or not entry['presets']
            ):
                raise ValueError('Invalid climate preset configuration')
            for preset, command in entry['presets'].items():
                if not re.fullmatch(TOPIC, preset):
                    raise ValueError('Invalid preset')
                validate_command(command)
        else:
            expected = {'command', 'timeoutSeconds'}
            if name in AUDIOS:
                expected.add('audioRoot')
                root = Path(entry['audioRoot'])
                if not root.is_absolute() or not root.is_dir():
                    raise ValueError('Invalid audio root')
            if set(entry) != expected:
                raise ValueError('Invalid operator command')
            validate_command(entry['command'])


def validate_notification(entry):
    required = {'endpoint', 'timeoutSeconds', 'topics'}
    if not required <= entry.keys() or entry.keys() - required - {'tokenEnvironment'}:
        raise ValueError('Invalid notification configuration')
    endpoint(entry['endpoint'])
    topics = entry['topics']
    if (
        not isinstance(topics, list)
        or not 1 <= len(topics) <= 64
        or any(not isinstance(topic, str) or not re.fullmatch(TOPIC, topic) for topic in topics)
        or len(set(topics)) != len(topics)
    ):
        raise ValueError('Invalid notification topics')
    if 'tokenEnvironment' in entry and (
        not isinstance(entry['tokenEnvironment'], str)
        or not re.fullmatch(r'[A-Z][A-Z0-9_]{0,95}', entry['tokenEnvironment'])
    ):
        raise ValueError('Invalid notification credential reference')


def publish_notification(config, arguments, opener):
    headers = {'Content-Type': 'application/json; charset=utf-8'}
    if 'tokenEnvironment' in config:
        token = os.environ.get(config['tokenEnvironment'])
        if not token or len(token) > 4096 or not re.fullmatch(r'[!-~]+', token):
            raise ValueError('The notification credential is unavailable')
        headers['Authorization'] = 'Bearer ' + token
    payload = {**arguments}
    if 'tags' in payload:
        payload['tags'] = payload['tags'].split(',')
    request = urllib.request.Request(
        config['endpoint'], data=json.dumps(payload).encode(), headers=headers, method='POST'
    )
    try:
        with opener.open(request, timeout=config['timeoutSeconds']) as response:
            body = response.read(OUTPUT_BYTES + 1)
        if len(body) > OUTPUT_BYTES:
            raise ResultUnknown()
        result = json.loads(body)
        event = result.get('id')
        if not isinstance(event, str) or not 1 <= len(event) <= 128:
            raise ResultUnknown()
        return {'output': event}
    except (OSError, ValueError, AttributeError) as error:
        raise ResultUnknown() from error


@contextmanager
def staged_audio(root, requested):
    root = Path(root).resolve(strict=True)
    source = (root / requested).resolve(strict=True)
    parts = source.relative_to(root).parts
    if not parts:
        raise ValueError('An audio file is required')
    directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    with ExitStack() as handles, TemporaryDirectory(prefix='armillary-audio-') as scratch:
        directory = os.open(root, directory_flags)
        handles.callback(os.close, directory)
        for part in parts[:-1]:
            directory = os.open(part, directory_flags, dir_fd=directory)
            handles.callback(os.close, directory)
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        file = os.open(parts[-1], flags, dir_fd=directory)
        staged = Path(scratch) / parts[-1]
        with os.fdopen(file, 'rb') as incoming, staged.open('wb') as outgoing:
            metadata = os.fstat(incoming.fileno())
            if not stat.S_ISREG(metadata.st_mode) or metadata.st_size > AUDIO_BYTES:
                raise ValueError('Audio file is not regular or exceeds its limit')
            remaining = AUDIO_BYTES
            while data := incoming.read(min(remaining + 1, 65536)):
                if len(data) > remaining:
                    raise ValueError('Audio file exceeds its limit')
                outgoing.write(data)
                remaining -= len(data)
        yield str(staged)


def command_arguments(name, arguments):
    if name == 'checkSteamFriends':
        return (str(arguments['days']),)
    if name == 'querySms':
        return (str(arguments['limit']), arguments.get('number', ''))
    if name == 'sendSms':
        return (arguments['phoneNumber'], arguments['message'])
    if name == 'deleteSms':
        return (str(arguments['deleteDbJunk']).lower(),)
    if name == 'acControl':
        return (arguments['mode'], str(arguments['temperature']), arguments['fan'])
    return ()


def invoke_operator(config, descriptor, supplied, opener):
    name = descriptor['name']
    entry = config[name]
    arguments = decode(descriptor['inputSchema'], supplied)
    if name == 'getPublicIp':
        with opener.open(entry['endpoint'], timeout=entry['timeoutSeconds']) as response:
            raw = response.read(129)
        if len(raw) > 128:
            raise ValueError('IP observation exceeds its limit')
        return {'ip': str(ipaddress.ip_address(raw.decode().strip()))}
    if name == 'sendNtfy':
        return publish_notification(entry, arguments, opener)
    command = entry['presets'][arguments['command']] if name == 'acDefault' else entry['command']
    try:
        if name in AUDIOS:
            with staged_audio(entry['audioRoot'], arguments['path']) as path:
                return {'output': run(command, entry['timeoutSeconds'], OUTPUT_BYTES, (path,))}
        positional = command_arguments(name, arguments)
        return {'output': run(command, entry['timeoutSeconds'], OUTPUT_BYTES, positional)}
    except ResultUnknown:
        if name in READ_ONLY:
            raise ValueError('Configured status observation failed') from None
        raise


def configuration(path):
    path = Path(path)
    if not path.is_absolute() or path.stat().st_size > 65536:
        raise ValueError('Invalid configuration')
    data = json.loads(path.read_text())
    if not isinstance(data, dict) or not data or set(data) - {'time', 'host', 'radio', 'operatorTools'}:
        raise ValueError('Unknown helper configuration')
    if 'time' in data:
        if set(data['time']) != {'timezone'}:
            raise ValueError('Time requires an explicit timezone')
        ZoneInfo(data['time']['timezone'])
    if 'host' in data:
        host = data['host']
        if (
            set(host) != {'commands', 'timeoutSeconds', 'maxOutputBytes'}
            or not 1 <= host['timeoutSeconds'] <= 15
            or not 256 <= host['maxOutputBytes'] <= 32768
            or not 1 <= len(host['commands']) <= 8
        ):
            raise ValueError('Invalid host bounds')
        for command in host['commands']:
            if not isinstance(command.get('name'), str) or not 1 <= len(command['name']) <= 128:
                raise ValueError('Invalid pinned status command')
            validate_command({key: value for key, value in command.items() if key != 'name'})
    if 'operatorTools' in data:
        validate_configuration(data['operatorTools'])
    if 'radio' in data:
        radio = data['radio']
        if set(radio) != {'endpoint', 'timeoutSeconds'} or not 1 <= radio['timeoutSeconds'] <= 15:
            raise ValueError('Invalid radio bounds')
        url = urllib.parse.urlsplit(radio['endpoint'])
        if (
            url.scheme not in {'http', 'https'}
            or not url.hostname
            or url.username
            or url.password
            or url.query
            or url.fragment
        ):
            raise ValueError('Invalid radio endpoint')
    return data


def status(command, config):
    try:
        output = run(command, config['timeoutSeconds'], config['maxOutputBytes'])
        return {'name': command['name'], 'status': 'ok', 'output': output}
    except (OSError, ResultUnknown, ValueError):
        return {
            'name': command['name'],
            'status': 'unavailable',
            'output': 'Status observation failed or exceeded its configured bounds.',
        }


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        raise ValueError('Redirects are not enabled')


def radio_status(config):
    # The supervisor supplies a cleared environment; this explicitly fixed endpoint
    # is the operator-authorized service, never a URL from tool arguments.
    opener = urllib.request.build_opener(NoRedirect())
    with opener.open(config['endpoint'], timeout=config['timeoutSeconds']) as response:
        content = response.read(262145)
    if len(content) > 262144:
        raise ValueError('Radio response exceeds its limit')
    data = json.loads(content)
    now, upcoming = data.get('now_playing') or {}, data.get('playing_next') or {}

    def text(value):
        return value if isinstance(value, str) and len(value) <= 4096 else None

    def boolean(value):
        return value if isinstance(value, bool) else None

    listeners = (data.get('listeners') or {}).get('total')
    return {
        'online': boolean(data.get('is_online')),
        'listeners': listeners if type(listeners) is int and listeners >= 0 else None,
        'nowPlaying': text((now.get('song') or {}).get('text')),
        'playlist': text(now.get('playlist')),
        'requested': boolean(now.get('is_request')),
        'nextSong': text((upcoming.get('song') or {}).get('text')),
    }


def invoke(config, name):
    if name == 'getCurrentTime' and 'time' in config:
        zone = config['time']['timezone']
        return {'time': datetime.now(ZoneInfo(zone)).isoformat(timespec='seconds'), 'timezone': zone}
    if name == 'getServerStatus' and 'host' in config:
        return {'observations': [status(command, config['host']) for command in config['host']['commands']]}
    if name == 'getRadioStatus' and 'radio' in config:
        return radio_status(config['radio'])
    raise ValueError('Helper is not configured')


def serve(config):
    revision = None
    enabled = {
        name: DESCRIPTORS[name]
        for key, name in [('time', 'getCurrentTime'), ('host', 'getServerStatus'), ('radio', 'getRadioStatus')]
        if key in config
    }
    operator_config = config.get('operatorTools', {})
    for descriptor in descriptors(operator_config):
        enabled[descriptor['name']] = descriptor
    opener = urllib.request.build_opener(NoRedirect())
    while True:
        line = sys.stdin.buffer.readline(LIMIT + 1)
        if not line:
            return
        if len(line) > LIMIT or not line.endswith(b'\n'):
            return
        try:
            request = json.loads(line)
            if request.get('jsonrpc') != '2.0':
                return
            if 'id' not in request:
                continue
            method, params = request.get('method'), request.get('params', {})
            modern = params.get('_meta', {}).get('io.modelcontextprotocol/protocolVersion') == MODERN
            if method == 'initialize' and revision is None:
                revision = params['protocolVersion']
                if revision not in VERSIONS or revision == MODERN:
                    raise ValueError('Unsupported revision')
                result = {
                    'protocolVersion': revision,
                    'capabilities': {'tools': {}},
                    'serverInfo': {'name': 'Armillary service helpers', 'version': '1'},
                }
            elif method == 'server/discover' and modern:
                revision = MODERN
                result = {
                    'resultType': 'complete',
                    'supportedVersions': [MODERN],
                    'capabilities': {'tools': {}},
                    '_meta': {
                        'io.modelcontextprotocol/serverInfo': {'name': 'Armillary service helpers', 'version': '1'}
                    },
                }
            elif revision and (revision != MODERN or modern):
                if method == 'tools/list':
                    result = {'tools': list(enabled.values())}
                elif method == 'ping':
                    result = {}
                elif method == 'tools/call':
                    name = params['name']
                    arguments = params.get('arguments', {})
                    if name not in enabled or (name not in operator_config and arguments != {}):
                        raise ValueError('Invalid helper call')
                    try:
                        output = (
                            invoke_operator(operator_config, enabled[name], arguments, opener)
                            if name in operator_config
                            else invoke(config, name)
                        )
                        result = {
                            'content': [{'type': 'text', 'text': json.dumps(output, ensure_ascii=False)}],
                            'structuredContent': output,
                            'isError': False,
                        }
                    except ResultUnknown:
                        # An interrupted effect remains unknown in the Host ledger.
                        return
                    except (OSError, ValueError):
                        result = {
                            'content': [{'type': 'text', 'text': 'Configured service call failed.'}],
                            'isError': True,
                        }
                else:
                    raise ValueError('Unsupported method')
                if revision == MODERN:
                    result['resultType'] = 'complete'
            else:
                raise ValueError('Protocol revision is not initialized')
            response = {'jsonrpc': '2.0', 'id': request['id'], 'result': result}
        except Exception:
            if not isinstance(locals().get('request'), dict) or 'id' not in request:
                return
            response = {
                'jsonrpc': '2.0',
                'id': request['id'],
                'error': {'code': -32602, 'message': 'Invalid or unsupported helper request'},
            }
        encoded = json.dumps(response, ensure_ascii=False)
        if len(encoded.encode()) > LIMIT:
            return
        print(encoded, flush=True)


if __name__ == '__main__':
    try:
        serve(configuration(sys.argv[1]))
    except Exception:
        print('Service helper configuration failed.', file=sys.stderr)
        sys.exit(1)
