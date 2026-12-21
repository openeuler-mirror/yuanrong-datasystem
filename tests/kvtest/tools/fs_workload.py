"""Execute one configured workload near the mount and return raw timings."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time


def verify_fixture(fd, case):
    if 'fixture_manifest' not in case:
        return
    fixture = os.open(case['fixture_root'], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
    try:
        manifest = case['fixture_manifest']
        if sorted(os.listdir(fixture)) != sorted(manifest):
            raise ValueError('fixture directory contents do not match the manifest')
        for name, expected in manifest.items():
            with os.fdopen(os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=fixture), 'rb') as source:
                digest = hashlib.sha256()
                for chunk in iter(lambda: source.read(1024 * 1024), b''):
                    digest.update(chunk)
            if digest.hexdigest() != expected:
                raise ValueError(f'fixture file digest mismatch: {name}')
    finally:
        os.close(fixture)


def run(mount, case, subdir=()):
    root = Path(mount).resolve(strict=True)
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        from fs_mount_probe import mounted_directory
        identity = mounted_directory(fd, str(root))
        for component in subdir:
            child = os.open(component, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        verify_fixture(fd, case)
        target = Path(f'/proc/self/fd/{fd}') / case['path']
        samples = []
        measured_from_ns = None
        for iteration in range(case['warmup'] + case['runs']):
            if iteration == case['warmup']:
                measured_from_ns = time.time_ns()
            start = time.monotonic_ns()
            operation = case['operation']
            if operation == 'grep':
                proc = subprocess.run(['rg', '--no-config', '--json', '--hidden', '--no-ignore',
                                       '-F', '-e', case['query'], '--', str(target)],
                                      capture_output=True, timeout=case['timeout'], pass_fds=(fd,))
                if proc.returncode not in (0, 1):
                    raise RuntimeError(proc.stderr.decode(errors='replace'))
                elapsed = time.monotonic_ns() - start
                matches = []
                for line in proc.stdout.splitlines():
                    event = json.loads(line)
                    if event['type'] == 'match':
                        data = event['data']
                        matches.append([os.path.relpath(data['path']['text'], target), data['line_number']])
                payload = json.dumps(sorted(matches), ensure_ascii=False, separators=(',', ':')).encode()
            elif operation == 'read':
                with os.fdopen(os.open(case['path'], os.O_RDONLY, dir_fd=fd), 'rb') as source:
                    payload = source.read(case['bytes'])
                elapsed = time.monotonic_ns() - start
            elif operation == 'readdir':
                entries = os.listdir(target)
                elapsed = time.monotonic_ns() - start
                payload = json.dumps(sorted(entries), ensure_ascii=False, separators=(',', ':')).encode()
            else:
                size = os.stat(case['path'], dir_fd=fd).st_size
                elapsed = time.monotonic_ns() - start
                payload = str(size).encode()
            digest = hashlib.sha256(payload).hexdigest()
            if digest != case['expected_sha256']:
                raise ValueError(f"answer digest mismatch: {digest}")
            if iteration >= case['warmup']:
                samples.append(elapsed)
        return {'samples_ns': samples, 'identity': identity, 'answer_sha256': digest,
                'measured_from_unix_ns': measured_from_ns, 'measured_until_unix_ns': time.time_ns()}
    finally:
        os.close(fd)


if __name__ == '__main__':
    print(json.dumps(run(*json.loads(sys.argv[1]))))
