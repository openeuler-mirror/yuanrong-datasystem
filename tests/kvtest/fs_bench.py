"""Run configured POSIX cases through the existing kvtest deployment inventory."""

import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import shlex
import subprocess

from fs_check import pod_placement


def parse_suite(path):
    suite = json.loads(Path(path).read_text())
    if not suite['cases'] or not re.fullmatch(r'[\w.-]+', suite['implementation']):
        raise ValueError('implementation and cases are required')
    if not isinstance(suite.get('comparison_group', ''), str):
        raise ValueError('comparison_group must be a string')
    ids = set()
    for case in suite['cases']:
        case.setdefault('warmup', 1)
        case.setdefault('timeout', 30)
        case.setdefault('runs', 5)
        name = case['id']
        if not re.fullmatch(r'[a-zA-Z0-9_-]+', name) or name in ids:
            raise ValueError(f'invalid or duplicate case ID: {name}')
        ids.add(name)
        path = PurePosixPath(case['path'])
        if path.is_absolute() or '..' in path.parts:
            raise ValueError('case path must remain relative to the fixture')
        if case['operation'] not in ('grep', 'read', 'stat', 'readdir'):
            raise ValueError('unsupported operation')
        if any(type(case[k]) is not int for k in ('runs', 'warmup', 'timeout')):
            raise ValueError('runs, warmup and timeout must be integers')
        if not (1 <= case['runs'] <= 10000 and 0 <= case['warmup'] <= 10000 and 1 <= case['timeout'] <= 3600):
            raise ValueError('invalid run or timeout bounds')
        if case['operation'] == 'read' and not 1 <= case['bytes'] <= 64 * 1024 ** 2:
            raise ValueError('read size outside supported range')
        for field in ('expected_sha256', 'dataset_sha256'):
            if not re.fullmatch('[0-9a-f]{64}', case[field]):
                raise ValueError(f'invalid {field}')
        if 'fixture_manifest' in case:
            fixture = PurePosixPath(case['fixture_root'])
            manifest = case['fixture_manifest']
            if fixture.is_absolute() or '..' in fixture.parts or not path.is_relative_to(fixture):
                raise ValueError('invalid fixture root')
            if not isinstance(manifest, dict) or not manifest or any(
                    name in ('', '.', '..') or '/' in name or not re.fullmatch('[0-9a-f]{64}', digest)
                    for name, digest in manifest.items()):
                raise ValueError('invalid fixture manifest')
            if hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest() != case['dataset_sha256']:
                raise ValueError('fixture manifest does not match the dataset digest')
    return suite


def run_suite(deployer, config, output):
    suite = parse_suite(config)
    output = Path(output)
    output.mkdir()
    (output / 'suite.json').write_text(json.dumps(suite, indent=2) + '\n')
    tools = Path(__file__).parent / 'tools'
    probe = (tools / 'fs_mount_probe.py').read_text().split("if __name__ == '__main__':")[0]
    workload = (tools / 'fs_workload.py').read_text().replace('        from fs_mount_probe import mounted_directory\n', '')
    program = probe + workload
    failed = False
    for case in suite['cases']:
        result = {'implementation': suite['implementation'], 'case': case, 'status': 'failed',
                  'comparison_group': suite.get('comparison_group', '')}
        try:
            node, = [n for n in deployer.nodes if n['instance_id'] == case['instance']]
            mount = node['fs_mount']
            if not PurePosixPath(mount).is_absolute():
                raise ValueError('fs_mount must be absolute')
            subdir = PurePosixPath(node.get('fs_subdir', '.'))
            if subdir.is_absolute() or '..' in subdir.parts:
                raise ValueError('fs_subdir must stay beneath the mount')
            result['fs_subdir'] = str(subdir)
            transport = deployer._transport(node)
            if transport not in ('ssh', 'localhost', 'kubectl') or not deployer._exec_target(node):
                raise ValueError('unsupported or missing execution target')
            result['transport'] = transport
            if transport == 'kubectl':
                if not node.get('fs_container'):
                    raise ValueError('fs_container is required')
                info = {'target': deployer._exec_target(node), 'namespace': deployer._namespace(node)}
                result['pod'] = pod_placement(info)
            payload = json.dumps([mount, case, subdir.parts])
            command = f'python3 -c {shlex.quote(program)} {shlex.quote(payload)}'
            proc = deployer.run_on(node, command, check=False,
                                   timeout=(case['runs'] + case['warmup']) * case['timeout'] + 15,
                                   container=node.get('fs_container'), log_command='kvtest fs-bench ' + case['id'])
            (output / (case['id'] + '.stderr')).write_text(proc.stderr)
            if proc.returncode:
                raise RuntimeError(f'workload exited {proc.returncode}')
            if transport == 'kubectl' and result['pod'] != pod_placement(info):
                raise RuntimeError('Pod changed during workload')
            observation = json.loads(proc.stdout)
            if (observation.get('answer_sha256') != case['expected_sha256']
                    or len(observation['samples_ns']) != case['runs']
                    or any(type(value) is not int or value <= 0 for value in observation['samples_ns'])):
                raise ValueError('incomplete or invalid workload result')
            result.update(observation, status='passed')
        except (ValueError, KeyError, TypeError, OSError, RuntimeError, subprocess.TimeoutExpired) as error:
            result['error'] = str(error)
            failed = True
        (output / (case['id'] + '.json')).write_text(json.dumps(result, indent=2) + '\n')
    return int(failed)
