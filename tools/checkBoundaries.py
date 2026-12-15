#!/usr/bin/env python3
"""Check repository boundaries and immutable Protocol artifacts without sibling source."""

from pathlib import Path
import hashlib
import json
import re
import tomllib

root = Path(__file__).resolve().parents[1]
allowed = {
    'ArmillarySandboxManager': {'ArmillaryServerPorts', 'ArmillaryProtocol'},
    'ArmillaryServerOrchestration': {'ArmillaryServerPorts', 'ArmillaryProtocol'},
    'Armillarium': {
        'ArmillarySandboxManager',  # Private transport client at the composition root only.
        'ArmillaryServerOrchestration',
        'ArmillaryServerCore',
        'ArmillaryServerPorts',
        'ArmillaryStore',
        'ArmillaryTools',
        'ArmillaryProtocol',
    },
    'ArmillaryServerPorts': {'ArmillaryProtocol', 'ArmillaryKernel'},
    'ArmillaryStore': {'ArmillaryServerPorts', 'ArmillaryProtocol'},
    'ArmillaryDrivers': {'ArmillaryServerPorts', 'ArmillaryProtocol'},
    'ArmillaryTools': {'ArmillaryServerPorts', 'ArmillaryProtocol'},
    'ArmillaryMemoryIndex': {'ArmillaryServerPorts', 'ArmillaryProtocol'},
    'ArmillaryGateway': {'ArmillaryServerPorts', 'ArmillaryProtocol'},
    'ArmillaryServerCore': {
        'ArmillaryGateway',
        'ArmillaryMemoryIndex',
        'ArmillaryServerPorts',
        'ArmillaryStore',
        'ArmillaryDrivers',
        'ArmillaryTools',
        'ArmillaryProtocol',
    },
}
workspace = tomllib.loads((root / 'Cargo.toml').read_text())['workspace']['dependencies']
members = tomllib.loads((root / 'Cargo.toml').read_text())['workspace']['members']
if set(members) != {
    'sandboxManager',
    'armillarium',
    'orchestration',
    'core/ports',
    'core/store',
    'core/drivers',
    'core/tools',
    'core/services',
    'core/memoryIndex',
    'core/gateway',
}:
    raise SystemExit('Unexpected Server workspace member')
for member in members:
    path = root / member / 'Cargo.toml'
    data = tomllib.loads(path.read_text())
    name = data['package']['name']
    if member.startswith('core/') and member != 'core/ports':
        port = data.get('dependencies', {}).get('ArmillaryServerPorts', {})
        if not isinstance(port, dict) or not port.get('workspace') or port.get('optional'):
            raise SystemExit(f'Missing required Server port dependency: {name}')
    for Table in [data, *data.get('target', {}).values()]:
        for Kind in ['dependencies', 'build-dependencies', 'dev-dependencies']:
            for Key, Spec in Table.get(Kind, {}).items():
                Base = path.parent
                if isinstance(Spec, dict) and Spec.get('workspace'):
                    Spec = workspace[Key]
                    Base = root
                Dependency = Spec.get('package', Key) if isinstance(Spec, dict) else Key
                if Kind != 'dev-dependencies':
                    if Dependency.startswith('Armillary') and Dependency not in allowed[name]:
                        raise SystemExit(f'Forbidden dependency: {name} -> {Dependency}')
                    if (
                        name != 'ArmillaryStore'
                        and not (name == 'ArmillarySandboxManager' and Dependency == 'sqlx')
                        and (
                            Dependency in {'sqlx', 'rusqlite', 'sqlite', 'libsqlite3-sys', 'diesel', 'sea-orm'}
                            or Dependency.startswith('sqlx-')
                        )
                    ):
                        raise SystemExit(f'Database access belongs to ArmillaryStore: {name} -> {Dependency}')
                    if name != 'Armillarium' and Dependency in {'axum', 'axum-core', 'actix-web', 'warp', 'rocket'}:
                        raise SystemExit(f'HTTP belongs to Armillarium: {name}')
                if (
                    isinstance(Spec, dict)
                    and 'path' in Spec
                    and not (Base / Spec['path']).resolve().is_relative_to(root)
                ):
                    raise SystemExit(f'External source path: {name}/{Key}')
for package in (root / 'vendor').iterdir():
    provenance = json.loads((package / 'provenance.json').read_text())
    actual = {str(p.relative_to(package)) for p in package.rglob('*') if p.is_file() and p.name != 'provenance.json'}
    expected = set(provenance['files'])
    if actual != expected:
        raise SystemExit(f'Unexpected artifact files: {package.name}')
    for name, expected in provenance['files'].items():
        if hashlib.sha256((package / name).read_bytes()).hexdigest() != expected:
            raise SystemExit(f'Protocol artifact drift: {package.name}/{name}')
for member in members:
    for path in (root / member / 'src').rglob('*.rs'):
        code = re.sub(r'//.*|"(?:[^"\\]|\\.)*"', '', path.read_text())
        # The standalone manager owns a separate receipt database. Its sole
        # database module must never become a general Server storage adapter.
        if member == 'armillarium' and 'ArmillarySandboxManager' in code:
            # Only the transport adapter may import the private client. Keep
            # manager dispatch, hypervisor backends and the journal out of HTTP.
            rest = re.sub(r'ArmillarySandboxManager::(?:Channel\b|\{Client, Credentials, RelayClient\})', '', code)
            if path != root / 'armillarium/src/SandboxManagement.rs' or 'ArmillarySandboxManager' in rest:
                raise SystemExit(f'Sandbox manager implementation leaked into the Host: {path}')
        if path == root / 'sandboxManager/src/Journal.rs':
            continue
        if member != 'core/store' and re.search(r'\b(?:sqlx|rusqlite|sqlite|libsqlite3_sys|diesel|sea_orm)\s*::', code):
            raise SystemExit(f'Database access belongs to ArmillaryStore: {path}')
        if member == 'orchestration' and re.search(r'\b(?:ArmillaryStore|Armillarium|axum)\b', code):
            raise SystemExit(f'Orchestration bypasses server ports: {path}')
for path in (root / 'core').rglob('*.rs'):
    text = path.read_text()
    if 'ArmillaryServerPorts::Engine' in text:
        raise SystemExit(f'Use RunPolicy for shared execution rules: {path}')
    if any(x in text for x in ['../Client', 'ArmillaryClientCore', 'ArmillaryClientOrchestration', 'ArmillaryCli']):
        raise SystemExit(f'Host/UI transport dependency: {path}')
    # Integration tests may host simulated inference APIs. Production Host code
    # remains listener-free, and axum must not enter regular crate dependencies.
    if 'use axum' in text and not {'tests', 'Tests'}.intersection(path.relative_to(root / 'core').parts):
        raise SystemExit(f'Host/UI transport dependency: {path}')
# Services own their state. Assembly and compatibility adapters live outside
# the service modules and can only reach them through their public methods.
services = root / 'core/services/src'
for module in (
    'Principals',
    'Configuration',
    'Session',
    'Approvals',
    'Accounting',
    'Gateway',
    'Workspace',
    'Tool',
    'JobApi',
    'Knowledge',
):
    for source in [services / f'{module}.rs', *(services / module).rglob('*.rs')]:
        code = re.sub(r'//.*|"(?:[^"\\]|\\.)*"', '', source.read_text())
        # Host also names a gateway owner variant and a device's remote peer.
        code = code.replace('GatewayCallOwner::Host(', '(')
        if re.search(r'\b(?:ServerCore|Host)\b', code):
            raise SystemExit(f'Service depends on Host: {source}')
kernel = json.loads((root / 'vendor/armillaryKernel/provenance.json').read_text())
protocol = json.loads((root / 'vendor/armillaryProtocolRust/provenance.json').read_text())
if kernel['protocolRevision'] != protocol['revision']:
    raise SystemExit('Kernel and Server Protocol revisions differ')
for path in (root / 'armillarium/src').rglob('*.rs'):
    if 'Runtime {' in path.read_text() or 'ArmillaryCli' in path.read_text():
        raise SystemExit(f'Unexpected application assembly: {path}')
print('Server boundaries and Protocol/Kernel provenance passed.')
