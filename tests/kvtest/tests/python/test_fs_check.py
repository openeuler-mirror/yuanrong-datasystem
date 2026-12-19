"""Check the filesystem case protocol, placement gating and remote command routing."""

import json
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from deploy_client import Deployer
from fs_check import run_check
from tools.fs_mount_probe import mounted_directory, probe


class FsCheckTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.nodes = [{'instance_id': i, 'host': 'host' + str(i), 'fs_mount': str(self.root)}
                      for i in range(2)]
        inventory = self.root / 'deploy.json'
        inventory.write_text(json.dumps({'nodes': self.nodes}))
        self.deploy = Deployer(str(inventory))
        self.boots = ['w', 'r']
        self.calls = []

    def exec_probe(self, node, cmd, **kwargs):
        action, mount, name, digest, timeout, identity = json.loads(shlex.split(cmd)[-1])
        idx = node['instance_id']
        self.calls.append(action)
        with patch('tools.fs_mount_probe.mounted_directory',
                   return_value={'boot_id': self.boots[idx], 'mount_id': str(10 + idx), 'fstype': 'fuse.ds'}):
            output = probe(action, mount, name, digest, timeout, identity)
        return subprocess.CompletedProcess([], 0, json.dumps(output), '')

    def check(self, timeout=1):
        with patch.object(self.deploy, 'run_on', side_effect=self.exec_probe):
            return run_check(self.deploy, 0, 1, timeout)

    def test_roundtrip(self):
        result = self.check()
        self.assertTrue(result['passed'], result)
        self.assertEqual(self.calls, ['inspect', 'inspect', 'publish', 'observe', 'cleanup'])
        self.assertEqual(result['phases']['publish']['sha256'], result['phases']['observe']['sha256'])
        self.assertFalse((self.root / result['run_file']).exists())

    def test_disjoint_filesystems(self):
        other = self.root / 'reader'
        other.mkdir()
        self.deploy.nodes[1]['fs_mount'] = str(other)
        result = self.check(.01)
        self.assertFalse(result['passed'])
        self.assertIn('deadline', result['error'])
        self.assertEqual(result['cleanup'], 'removed')

    def test_same_kernel(self):
        self.boots[1] = self.boots[0]
        result = self.check()
        self.assertFalse(result['passed'])
        self.assertNotIn('publish', self.calls)

    def test_same_node_with_distinct_mounts(self):
        self.boots[1] = self.boots[0]
        with patch.object(self.deploy, 'run_on', side_effect=self.exec_probe):
            result = run_check(self.deploy, 0, 1, 1, same_node=True)
        self.assertTrue(result['passed'], result)
        self.assertEqual(result['topology'], 'same-node')

    def test_interrupted_control_leaves_filename_before_publish(self):
        evidence = []

        def checkpoint(report):
            evidence.append(report['run_file'])
            raise OSError('no durable result')

        with patch.object(self.deploy, 'run_on', side_effect=self.exec_probe):
            report = run_check(self.deploy, 0, 1, 1, checkpoint)
        self.assertEqual(evidence, [report['run_file']])
        self.assertNotIn('publish', self.calls)
        self.assertFalse(report['passed'])

    def test_replaced_content_is_retained(self):
        original = self.exec_probe

        def overwrite_before_read(node, cmd, **kwargs):
            action, mount, name, *_ = json.loads(shlex.split(cmd)[-1])
            if action == 'observe':
                (Path(mount) / name).write_bytes(b'unexpected')
            return original(node, cmd, **kwargs)

        with patch.object(self.deploy, 'run_on', side_effect=overwrite_before_read):
            result = run_check(self.deploy, 0, 1, 1)
        self.assertFalse(result['passed'])
        self.assertIn('digest mismatch', result['error'])
        self.assertIn('cleanup_error', result)
        self.assertEqual((self.root / result['run_file']).read_bytes(), b'unexpected')

    def test_container_and_placement(self):
        for node in self.deploy.nodes:
            node.update(transport='kubectl', pod_name=node.pop('host'), fs_container='runner')
        with patch('fs_check.pod_placement', side_effect=lambda info: {'uid': info['target'], 'node': 'same'}):
            self.assertIn('distinct nodes', self.check()['error'])
        with patch('subprocess.run') as sub:
            self.deploy.run_on(self.deploy.nodes[0], 'true', container='runner')
            argv = sub.call_args.args[0]
            self.assertEqual(argv, ['kubectl', 'exec', 'host0', '-n', 'default', '-c', 'runner', '--', 'sh', '-c', 'true'])
        with patch('subprocess.run') as sub:
            self.deploy.run_on(self.nodes[0], 'true')
            self.assertEqual(sub.call_args.args[0][0], 'ssh')

    def test_mountinfo_requires_exact_fuse(self):
        def contents(path):
            if 'fdinfo' in str(path):
                return 'mnt_id:\t177\n'
            if 'mountinfo' in str(path):
                return r'177 15 0:55 / /work\040dir rw - fuse.ds ds rw' + '\n'
            return 'boot\n'
        with patch.object(Path, 'read_text', contents):
            self.assertEqual(mounted_directory(8, '/work dir')['fstype'], 'fuse.ds')
            with self.assertRaises(ValueError):
                mounted_directory(8, '/work dir/sub')


if __name__ == '__main__':
    unittest.main()
