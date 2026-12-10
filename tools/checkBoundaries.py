#!/usr/bin/env python3
"""Check repository boundaries and immutable Protocol artifacts without sibling source."""

from pathlib import Path
import hashlib
import json
import tomllib

root = Path(__file__).resolve().parents[1]
allowed = {
    'armillaryCore': {'armillaryProtocol'},
    'armillaryStore': {'armillaryCore', 'armillaryProtocol'},
    'armillaryDrivers': {'armillaryCore', 'armillaryProtocol'},
    'armillaryTools': {'armillaryCore', 'armillaryProtocol'},
    'armillarium': {
        'armillaryHost',
        'armillaryCore',
        'armillaryStore',
        'armillaryDrivers',
        'armillaryTools',
        'armillaryProtocol',
    },
}
workspace = tomllib.loads((root / 'Cargo.toml').read_text())['workspace']['dependencies']
for path in (root / 'crates').glob('*/Cargo.toml'):
    data = tomllib.loads(path.read_text())
    name = data['package']['name']
    for dependency, spec in data.get('dependencies', {}).items():
        if dependency.startswith('armillary') and dependency not in allowed[name]:
            raise SystemExit(f'Forbidden dependency: {name} -> {dependency}')
        if isinstance(spec, dict) and spec.get('workspace'):
            spec = workspace[dependency]
            base = root
        else:
            base = path.parent
        if isinstance(spec, dict) and 'path' in spec and not (base / spec['path']).resolve().is_relative_to(root):
            raise SystemExit(f'External source path: {name}/{dependency}')
for package in (root / 'vendor').iterdir():
    provenance = json.loads((package / 'provenance.json').read_text())
    actual = {
        str(p.relative_to(package)) for p in package.rglob('*') if p.is_file() and p != package / 'provenance.json'
    }
    expected = set(provenance['files'])
    if actual != expected:
        raise SystemExit(f'Unexpected artifact files: {package.name}')
    for name, expected in provenance['files'].items():
        if hashlib.sha256((package / name).read_bytes()).hexdigest() != expected:
            raise SystemExit(f'Protocol artifact drift: {package.name}/{name}')
for path in (root / 'crates').rglob('*.rs'):
    if '../Client' in path.read_text() or 'armillaryCli' in path.read_text():
        raise SystemExit(f'Client source dependency: {path}')
runtime = json.loads((root / 'vendor/armillaryRuntime/provenance.json').read_text())
protocol = json.loads((root / 'vendor/armillaryProtocolRust/provenance.json').read_text())
if runtime['protocolRevision'] != protocol['revision']:
    raise SystemExit('Runtime and Server Protocol revisions differ')
if {p.name for p in (root / 'crates').iterdir()} != {'armillarium'}:
    raise SystemExit('Shared runtime source belongs in the Runtime repository')
for path in (root / 'crates/armillarium/src').glob('*.rs'):
    if 'Runtime {' in path.read_text():
        raise SystemExit('Server must use shared Host assembly')
print('Server boundaries and Protocol/Runtime provenance passed.')
