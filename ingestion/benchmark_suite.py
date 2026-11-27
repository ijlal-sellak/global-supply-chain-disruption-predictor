"""Run comparable profiles sequentially; preserve each run and aggregate measured values."""
import argparse
import csv
import json
from pathlib import Path
import uuid
import subprocess
from ingestion.benchmark import parser, run_benchmark


def export(directory):
    directory = Path(directory)
    results = [json.loads(p.read_text(encoding='utf-8')) for p in sorted((directory / 'runs').glob('*.json'))]
    (directory / 'benchmark_results.json').write_text(json.dumps(results, indent=2), encoding='utf-8')
    rows = []
    for result in results:
        row = {key: value for key, value in result.items() if not isinstance(value, (dict, list))}
        for metric in ('ack_latency', 'end_to_end_latency'):
            row.update({metric + '_' + key: value for key, value in result[metric].items()})
        rows.append(row)
    if rows:
        with (directory / 'benchmark_results.csv').open('w', newline='', encoding='utf-8') as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    lines = ['|Run|Profil|Volume|Ack|Lus|Débit e/s|P95 ack ms|P95 bout-en-bout ms|Statut|',
             '|---|---|---:|---:|---:|---:|---:|---:|---|']
    for r in results:
        lines.append(f"|{r['run_id']}|{r['profile']}|{r['volume']}|{r['acknowledged']}|{r['consumed']}|{r['throughput_per_second']:.2f}|{r['ack_latency']['p95_ms']}|{r['end_to_end_latency']['p95_ms']}|{r['status']}|")
    (directory / 'benchmark_summary.md').write_text('\n'.join(lines) + '\n', encoding='utf-8')
    return results


def figures(directory):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    from statistics import mean
    directory = Path(directory)
    results = export(directory)
    destination = directory.parent / 'figures'
    destination.mkdir(parents=True, exist_ok=True)
    for field, filename, ylabel in [('throughput_per_second', 'throughput_comparison.png', 'Événements / seconde'),
                                     ('error_rate', 'error_rate_comparison.png', 'Taux de non-livraison'),
                                     ('duration_seconds', 'duration_comparison.png', 'Durée en secondes')]:
        fig, ax = plt.subplots(figsize=(8, 5))
        for profile in sorted({r['profile'] for r in results}):
            volumes = sorted({r['volume'] for r in results if r['profile'] == profile})
            ax.plot(volumes, [mean(r[field] for r in results if r['profile'] == profile and r['volume'] == n) for n in volumes], 'o-', label=profile)
        ax.set(xlabel='Volume (échelle logarithmique)', ylabel=ylabel, xscale='log')
        ax.legend(); ax.grid(alpha=.3); fig.tight_layout(); fig.savefig(destination / filename, dpi=160); plt.close(fig)
    fig, ax = plt.subplots(figsize=(9, 5))
    for profile in sorted({r['profile'] for r in results}):
        volumes = sorted({r['volume'] for r in results if r['profile'] == profile})
        for percentile, style in [('p95_ms', '-'), ('p99_ms', '--')]:
            ax.plot(volumes, [mean(r['end_to_end_latency'][percentile] for r in results if r['profile'] == profile and r['volume'] == n) for n in volumes], marker='o', linestyle=style, label=profile + ' ' + percentile)
    ax.set(xlabel='Volume', ylabel='Latence émission → consommation (ms, logarithmique)', xscale='log', yscale='log')
    ax.legend(); ax.grid(alpha=.3); fig.tight_layout(); fig.savefig(destination / 'latency_comparison.png', dpi=160); plt.close(fig)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input', required=True)
    p.add_argument('--output', default='docs/week6/member2/results')
    p.add_argument('--repeats', type=int, default=2)
    p.add_argument('--volumes', nargs='+', type=int, default=[100, 1000, 10000, 50000])
    p.add_argument('--screenshots', action='store_true', help='capture actual foreground desktop; inspect before committing')
    args = p.parse_args()
    failures = 0
    for repetition in range(args.repeats):
        # Rotate execution order to reduce systematic warmup bias.
        profiles = ['baseline', 'reliability', 'throughput']
        profiles = profiles[repetition % 3:] + profiles[:repetition % 3]
        for volume in args.volumes:
            for profile in profiles:
                run_id = f'{profile}-{volume}-r{repetition + 1}-{uuid.uuid4().hex[:6]}'
                config = parser().parse_args(['--input', args.input, '--records', str(volume), '--profile', profile,
                                               '--run-id', run_id, '--output', str(Path(args.output) / 'runs' / (run_id + '.json'))])
                result = run_benchmark(config)
                if args.screenshots:
                    destination = Path(args.output).parent / 'screenshots' / (run_id + '.png')
                    subprocess.run(['powershell', '-NoProfile', '-File', 'ingestion/capture_week6.ps1',
                                    '-Output', str(destination)], check=True)
                failures += result['status'] != 'passed'
                export(args.output)
    figures(args.output)
    return int(bool(failures))


if __name__ == '__main__':
    raise SystemExit(main())
