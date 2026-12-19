"""Linux endpoint for kvtest fs-check. Runs inside the calling workload's mount namespace."""

import hashlib
import json
import os
import re
import sys
import time
from pathlib import Path


def mounted_directory(fd, mount):
    fdinfo = Path('/proc/self/fdinfo', str(fd)).read_text()
    mount_id = re.search(r'^mnt_id:\s*(\d+)$', fdinfo, re.M).group(1)
    for row in Path('/proc/self/mountinfo').read_text().splitlines():
        fields, fs = row.split(' - ', 1)
        parts = fields.split()
        if parts[0] != mount_id:
            continue
        path = re.sub(r'\\([0-7]{3})', lambda m: chr(int(m[1], 8)), parts[4])
        fstype = fs.split()[0]
        if path == mount and (fstype in ('fuse', 'fuseblk') or fstype.startswith('fuse.')):
            boot_id = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
            if not boot_id:
                raise ValueError('unavailable Linux boot ID')
            return {'mount_id': mount_id, 'fstype': fstype, 'boot_id': boot_id}
    raise ValueError('expected an exact Linux FUSE mount: ' + mount)


def file_digest(fd, name):
    with os.fdopen(os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=fd), 'rb') as src:
        return hashlib.sha256(src.read(4097)).hexdigest()


def probe(action, mount, name, expected, timeout, identity):
    if not re.fullmatch(r'\.kvtest-[a-f0-9]{32}', name):
        raise ValueError('invalid run filename')
    mount = os.path.realpath(mount)
    fd = os.open(mount, os.O_DIRECTORY | os.O_RDONLY)
    try:
        current = mounted_directory(fd, mount)
        if action == 'inspect':
            return current
        if current != identity:
            raise RuntimeError('node or mount changed since preflight')
        if action == 'publish':
            data = os.urandom(4096)
            flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW
            with os.fdopen(os.open(name, flags, 0o644, dir_fd=fd), 'wb') as dest:
                dest.write(data)
                dest.flush()
                os.fsync(dest.fileno())
            return {'sha256': hashlib.sha256(data).hexdigest()}
        if action == 'observe':
            start = time.monotonic()
            attempts = 0
            while True:
                attempts += 1
                try:
                    actual = file_digest(fd, name)
                except FileNotFoundError:
                    actual = None
                elapsed = time.monotonic() - start
                if actual is not None and actual != expected:
                    raise ValueError('published content digest mismatch')
                if elapsed > timeout:
                    raise TimeoutError('visibility deadline exceeded')
                if actual is not None:
                    return {'sha256': actual, 'attempts': attempts, 'observer_seconds': elapsed}
                time.sleep(min(0.05, timeout - elapsed))
        if action == 'cleanup' and file_digest(fd, name) == expected:
            os.unlink(name, dir_fd=fd)
            return {'removed': True}
        raise ValueError('unsupported action or unexpected file during cleanup')
    finally:
        os.close(fd)


if __name__ == '__main__':
    print(json.dumps(probe(*json.loads(sys.argv[1]))))
