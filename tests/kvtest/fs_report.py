"""Render comparable kvtest filesystem samples as an offline HTML report."""

import argparse
from collections import defaultdict
from html import escape
import json
import math
from pathlib import Path
import statistics


def render(paths):
    groups = defaultdict(list)
    failures = []
    for source in paths:
        for path in sorted(Path(source).glob('*.json')):
            if path.name == 'suite.json':
                continue
            result = json.loads(path.read_text())
            if result['status'] != 'passed':
                failures.append((source, result['case']['id'], result.get('error', 'failed')))
                continue
            case = dict(result['case'])
            case.pop('instance')
            key = (result['transport'], result.get('comparison_group', ''), json.dumps(case, sort_keys=True))
            groups[key].append((result['implementation'], str(source), result['samples_ns']))
    page = ['<!doctype html><meta charset=utf-8><title>Agent FS benchmark</title>',
            '<style>body{font:16px system-ui;max-width:65rem;margin:2rem auto;padding:0 1rem}'
            'table{border-collapse:collapse;margin:1rem auto;width:100%}td,th{padding:.5rem;text-align:left}'
            'tr{border-bottom:1px solid #c9d5df}meter{width:9em}caption{caption-side:bottom;text-align:center}</style>',
            '<h1>Agent FS benchmark</h1><p>Lower median is better. Each row is one run. '
            'Rows share the exact case configuration, answer digest, declared corpus digest and transport.</p>']
    wins = defaultdict(int)
    coverage = defaultdict(int)
    for (transport, comparison, config), rows in sorted(groups.items()):
        case = json.loads(config)
        page.append(f'<h2>{escape(case["id"])} · {escape(transport)} · {escape(comparison or "default")}</h2>')
        implementations = defaultdict(list)
        for implementation, _, samples in rows:
            implementations[implementation].append(statistics.median(samples))
        medians = {name: statistics.median(values) for name, values in implementations.items()}
        if len(medians) > 1:
            for name, median in medians.items():
                coverage[name] += 1
                if median == min(medians.values()):
                    wins[name] += 1
        ranking = sorted(medians, key=lambda name: (medians[name], name))
        page.append('<ol>' + ''.join(f'<li>{escape(name)} · {medians[name] / 1e6:.3f} ms '
                                     f'({len(implementations[name])} runs)</li>' for name in ranking) + '</ol>')
        page.append('<table><caption>Verified mounted filesystem runs</caption><thead><tr>'
                    '<th>Implementation</th><th>Run</th><th>Samples</th><th>Median (ms)</th>'
                    '<th>p95 (ms)</th></tr></thead><tbody>')
        maximum = max(statistics.median(row[2]) for row in rows)
        for implementation, run, samples in sorted(rows, key=lambda row: statistics.median(row[2])):
            med = statistics.median(samples)
            p95 = sorted(samples)[math.ceil(.95 * len(samples)) - 1]
            page.append(f'<tr><th>{escape(implementation)}</th><td>{escape(run)}</td><td>{len(samples)}</td>'
                        f'<td>{med / 1e6:.3f} <meter max="{maximum}" value="{med}"></meter></td>'
                        f'<td>{p95 / 1e6:.3f}</td></tr>')
        page.append('</tbody></table>')
    if coverage:
        page.insert(3, '<h2>Comparison coverage</h2><ul>' + ''.join(
            f'<li>{escape(name)} · fastest or tied in {wins[name]} of {coverage[name]} comparable cases</li>'
            for name in sorted(coverage)) + '</ul>')
    if failures:
        page.append('<h2>Failed cases</h2><ul>')
        page.extend(f'<li>{escape(str(run))} · {escape(case)} · {escape(error)}</li>' for run, case, error in failures)
        page.append('</ul>')
    return '\n'.join(page)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('runs', nargs='+')
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    Path(args.output).write_text(render(args.runs))
