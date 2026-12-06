#!/usr/bin/env python3
"""Render a telemetry-only Streaming ConfigMap from the live mounted source."""
import argparse
import ast
from hashlib import sha256
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASE_FILES = ('submit.sh', 'speed_layer.py', 'jobs_common.py', 'provinces.py', 'textnorm.py')
CONF = {
    'spark.ui.retainedJobs': 100,
    'spark.ui.retainedStages': 200,
    'spark.sql.ui.retainedExecutions': 100,
    'spark.sql.streaming.numRecentProgressUpdates': 50,
}
VERIFY = """from hashlib import sha256
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parent
hashes = json.loads((root / 'streaming-checksums.json').read_bytes())
required = {'submit.sh', 'speed_layer.py', 'jobs_common.py', 'provinces.py', 'textnorm.py',
            'driver_telemetry.py', 'verify_streaming_bundle.py'}
if set(hashes) != required:
    raise SystemExit('Streaming checksum manifest has an invalid file set')
digest = sha256(json.dumps(hashes, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
if digest != sys.argv[1]:
    raise SystemExit('Streaming artifact fingerprint mismatch')
for name, expected in hashes.items():
    if sha256((root / name).read_bytes()).hexdigest() != expected:
        raise SystemExit(f'Streaming file checksum mismatch: {name}')
print('STREAM_ARTIFACT ' + digest, flush=True)
"""


class ExecutionContract(ast.NodeTransformer):
    """Ignore only the two reviewed calls that write diagnostics."""

    def visit_ImportFrom(self, node):
        if node.module == 'driver_telemetry':
            if [alias.name for alias in node.names] != ['emit_memory', 'emit_progress']:
                raise ValueError('Unexpected Streaming telemetry imports')
            return None
        return node

    def visit_FunctionDef(self, node):
        if node.name != 'report_progress':
            return node
        return self.generic_visit(node)

    def visit_Expr(self, node):
        call = node.value
        if isinstance(call, ast.Call) and isinstance(call.func, ast.Name):
            argument = {'emit_memory': 'spark', 'emit_progress': 'p'}.get(call.func.id)
            if argument and not call.keywords and len(call.args) == 1 and isinstance(call.args[0], ast.Name) and call.args[0].id == argument:
                return None
        return node


def execution_contract(code):
    return ast.dump(ExecutionContract().visit(ast.parse(code)), include_attributes=False)


def build(live, source=ROOT):
    metadata = live['metadata']
    if metadata['namespace'] != 'music' or metadata['name'] != 'spark-code':
        raise ValueError('Expected a snapshot of the production music/spark-code ConfigMap')
    files = {name: live['data'][name] for name in BASE_FILES}
    candidate = (source / 'spark/speed_layer.py').read_text(encoding='utf8')
    if execution_contract(files['speed_layer.py']) != execution_contract(candidate):
        raise ValueError('Streaming business logic, query topology or sink behavior differs from the live artifact')
    files['speed_layer.py'] = candidate
    shell = files['submit.sh']
    anchor = next((line for line in shell.splitlines(keepends=True)
                   if 'spark.sql.streaming.minBatchesToRetain=' in line and line.endswith('\\\n')), None)
    if not anchor or shell.count(anchor) != 1 or any(key in shell for key in CONF):
        raise ValueError('Unexpected live spark-submit configuration')
    options = ''.join('  --conf ' + key + '=' + str(value) + ' \\' + '\n' for key, value in CONF.items())
    files['submit.sh'] = shell.replace(anchor, anchor + options, 1)
    files['driver_telemetry.py'] = (source / 'spark/driver_telemetry.py').read_text(encoding='utf8')
    files['verify_streaming_bundle.py'] = VERIFY
    for name, code in files.items():
        if name.endswith('.py'):
            compile(code, name, 'exec')
    hashes = {name: sha256(code.encode()).hexdigest() for name, code in files.items()}
    digest = sha256(json.dumps(hashes, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    files['streaming-checksums.json'] = json.dumps(hashes, sort_keys=True)
    return {'apiVersion': 'v1', 'kind': 'ConfigMap', 'immutable': True,
            'metadata': {'name': 'streaming-code-' + digest[:16], 'namespace': 'music',
                         'annotations': {'trend2playlist.io/code-sha256': digest,
                                         'trend2playlist.io/base-config-uid': metadata['uid']}},
            'data': files}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--live-config', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    document = build(json.loads(args.live_config.read_text(encoding='utf-8-sig')))
    args.output.write_text(json.dumps(document, ensure_ascii=False, indent=2), encoding='utf8')
    print(document['metadata']['name'], document['metadata']['annotations']['trend2playlist.io/code-sha256'])


if __name__ == '__main__':
    main()
