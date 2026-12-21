import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

KVTEST = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(KVTEST), str(KVTEST / 'tools')]

from fs_bench import parse_suite
from fs_workload import run


class FsWorkloadTest(unittest.TestCase):
    def test_scoped_mount_verifies_fixture_and_collects_requested_samples(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            fixture = root / 'resources' / 'fixture'
            fixture.mkdir(parents=True)
            (fixture / 'doc').write_bytes(b'agent')
            digest = hashlib.sha256(b'agent').hexdigest()
            manifest = {'doc': digest}
            config = root / 'suite.json'
            config.write_text(json.dumps({'implementation': 'sample', 'cases': [{
                'id': 'read', 'operation': 'read', 'path': 'fixture/doc',
                'fixture_root': 'fixture', 'fixture_manifest': manifest,
                'dataset_sha256': hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest(),
                'bytes': 5, 'expected_sha256': digest, 'runs': 3,
            }]}))
            case = parse_suite(config)['cases'][0]
            with patch('fs_mount_probe.mounted_directory', return_value={'fstype': 'fuse.test'}):
                self.assertEqual(len(run(root, case, ('resources',))['samples_ns']), 3)
                (fixture / 'extra').touch()
                with self.assertRaisesRegex(ValueError, 'contents do not match'):
                    run(root, case, ('resources',))
                (root / 'redirect').symlink_to(root / 'resources')
                with self.assertRaises(OSError):
                    run(root, case, ('redirect',))


if __name__ == '__main__':
    unittest.main()
