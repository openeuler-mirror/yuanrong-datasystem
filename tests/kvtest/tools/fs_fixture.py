"""Create a deterministic sample corpus and JSON benchmark suite."""

import argparse
import hashlib
import json
from pathlib import Path


def digest(data):
    return hashlib.sha256(data).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mount', type=Path)
    parser.add_argument('--implementation', required=True)
    parser.add_argument('--instance', type=int, default=0)
    parser.add_argument('--suite', required=True, type=Path)
    parser.add_argument('--runs', type=int, default=5, choices=range(1, 1001), metavar='1..1000')
    parser.add_argument('--warmup', type=int, default=1, choices=range(0, 101), metavar='0..100')
    args = parser.parse_args()
    root = args.mount / 'kvtest-fs-fixture-v1'
    root.mkdir()
    contents = {'a.txt': b'hello agent\nsecond line\n', 'b.txt': b'independent file\n'}
    for name, content in contents.items():
        (root / name).write_bytes(content)
    manifest = {name: digest(content) for name, content in contents.items()}
    corpus = digest(json.dumps(manifest, sort_keys=True).encode())
    defaults = {'instance': args.instance, 'dataset_sha256': corpus, 'runs': args.runs, 'warmup': args.warmup,
                'fixture_root': root.name, 'fixture_manifest': manifest}
    cases = [
        dict(defaults, id='small_read', operation='read', path=root.name + '/a.txt',
             bytes=len(contents['a.txt']), expected_sha256=manifest['a.txt']),
        dict(defaults, id='small_stat', operation='stat', path=root.name + '/a.txt',
             expected_sha256=digest(str(len(contents['a.txt'])).encode())),
        dict(defaults, id='small_readdir', operation='readdir', path=root.name,
             expected_sha256=digest(json.dumps(sorted(contents), separators=(',', ':')).encode())),
        dict(defaults, id='small_grep', operation='grep', path=root.name, query='hello agent',
             expected_sha256=digest(b'[["a.txt",1]]')),
    ]
    with args.suite.open('x') as out:
        json.dump({'implementation': args.implementation, 'cases': cases}, out, indent=2)
        out.write('\n')


if __name__ == '__main__':
    main()
