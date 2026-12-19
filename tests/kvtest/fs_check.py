"""Two-node, mounted POSIX publish/observe check using the kvtest deployment inventory."""

import json
import math
import os
import shlex
import subprocess
import uuid
from pathlib import Path


def pod_placement(info):
    proc = subprocess.run(['kubectl', 'get', 'pod', info['target'], '-n', info['namespace'],
                           '-o', 'json'], capture_output=True, text=True, timeout=15, check=False)
    if proc.returncode:
        raise RuntimeError('unable to resolve Pod placement: ' + proc.stderr.strip()[-400:])
    pod = json.loads(proc.stdout)
    uid = pod.get('metadata', {}).get('uid')
    node = pod.get('spec', {}).get('nodeName')
    if not uid or not node:
        raise ValueError('Pod must be scheduled and have a UID')
    return {'uid': uid, 'node': node}


def run_check(deployer, writer_id, reader_id, timeout, before_publish=None, *, same_node=False):
    run_name = '.kvtest-' + uuid.uuid4().hex
    report = {'schema': 1, 'case': 'fsync_visibility', 'run_file': run_name, 'passed': False, 'topology': 'same-node' if same_node else 'cross-node',
              'roles': {}, 'phases': {}, 'cleanup': 'no acknowledged write'}
    source = (Path(__file__).parent / 'tools' / 'fs_mount_probe.py').read_text()
    endpoints = {}

    def invoke(role, action, digest=''):
        node = endpoints[role]
        info = report['roles'][role]
        payload = [action, info['mount'], run_name, digest, timeout, info.get('identity')]
        cmd = 'python3 -c ' + shlex.quote(source) + ' ' + shlex.quote(json.dumps(payload))
        proc = deployer.run_on(node, cmd, check=False, timeout=timeout + 15,
                               container=node.get('fs_container'), log_command=f'kvtest fs-check {role}/{action}')
        if proc.returncode:
            raise RuntimeError(f'{role}/{action}: {proc.stderr.strip()[-600:]}')
        return json.loads(proc.stdout)

    try:
        if writer_id == reader_id or not math.isfinite(timeout) or timeout <= 0:
            raise ValueError('need distinct writer/reader IDs and a positive finite timeout')
        for role, instance in [('writer', writer_id), ('reader', reader_id)]:
            matches = [n for n in deployer.nodes if n.get('instance_id') == instance]
            if len(matches) != 1:
                raise ValueError(f'expected exactly one instance {instance}')
            node = matches[0]
            transport = deployer._transport(node)
            mount = node.get('fs_mount')
            if not isinstance(mount, str) or not os.path.isabs(mount):
                raise ValueError(f'{role}: fs_mount must be absolute')
            if transport not in ('ssh', 'localhost', 'kubectl') or not deployer._exec_target(node):
                raise ValueError(f'{role}: invalid deployment target')
            if transport == 'ssh' and not node.get('host'):
                raise ValueError(f'{role}: missing SSH host')
            if transport == 'kubectl' and not node.get('fs_container'):
                raise ValueError(f'{role}: specify fs_container for the mount namespace')
            endpoints[role] = node
            info = {'instance_id': instance, 'transport': transport, 'mount': mount,
                    'target': deployer._exec_target(node)}
            if transport == 'kubectl':
                info.update(namespace=deployer._namespace(node), container=node['fs_container'])
                info['pod'] = pod_placement(info)
            report['roles'][role] = info
            info['identity'] = invoke(role, 'inspect')
        writer = report['roles']['writer']['identity']
        reader = report['roles']['reader']['identity']
        share_kernel = writer['boot_id'] == reader['boot_id']
        if same_node:
            if not share_kernel or writer['mount_id'] == reader['mount_id']:
                raise ValueError('same-node case needs distinct mounts on one Linux kernel')
        elif share_kernel:
            raise ValueError('endpoints share a kernel boot ID; two Linux nodes required')
        pods = [role['pod']['node'] for role in report['roles'].values() if 'pod' in role]
        if len(pods) == 2 and ((pods[0] == pods[1]) != same_node):
            raise ValueError('writer and reader Pods must be scheduled on ' +
                             ('the same node' if same_node else 'distinct nodes'))
        report['cleanup'] = 'publish attempted; inspect run_file if acknowledgement is lost'
        if before_publish:
            before_publish(report)
        report['phases']['publish'] = invoke('writer', 'publish')
        digest = report['phases']['publish']['sha256']
        try:
            report['phases']['observe'] = invoke('reader', 'observe', digest)
            for role in report['roles'].values():
                if 'pod' in role and pod_placement(role) != role['pod']:
                    raise ValueError('Pod placement or UID changed during this run')
        finally:
            report['cleanup'] = 'pending'
            try:
                invoke('writer', 'cleanup', digest)
                report['cleanup'] = 'removed'
            except subprocess.TimeoutExpired:
                report['cleanup_error'] = 'endpoint cleanup timed out'
            except (OSError, ValueError, RuntimeError) as error:
                report['cleanup_error'] = str(error)
        report['passed'] = report['cleanup'] == 'removed'
    except subprocess.TimeoutExpired:
        report['error'] = 'endpoint command timed out'
    except (OSError, ValueError, RuntimeError) as error:
        report['error'] = str(error)
    return report
