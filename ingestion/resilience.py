"""Explicit opt-in fault injection restricted to the dedicated member2-week6 container."""
import argparse
import json
from pathlib import Path
import subprocess
import threading
import time
import uuid
from ingestion.benchmark import parser as benchmark_parser, run_benchmark

CONTAINER = 'member2-week6-kafka'


def docker(action):
    inspect = subprocess.run(['docker', '--context', 'desktop-linux', 'inspect', CONTAINER],
                             capture_output=True, text=True, check=True)
    info = json.loads(inspect.stdout)[0]
    labels = info['Config'].get('Labels', {})
    if (labels.get('com.docker.compose.project') != 'member2-week6'
            or info['Name'] != '/' + CONTAINER):
        raise RuntimeError('Refusing fault injection outside the dedicated week6 project')
    if action not in ('stop', 'start'):
        raise ValueError('Unsupported action')
    command = ['docker', '--context', 'desktop-linux', action]
    if action == 'stop':
        command += ['--time', '2']
    subprocess.run(command + [CONTAINER], capture_output=True, text=True, check=True, timeout=60)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--execute-isolated-faults', action='store_true', required=True)
    p.add_argument('--input', default='ingestion/fixtures/week5/valid_100.jsonl')
    p.add_argument('--output', default='docs/week6/member2/results/resilience')
    p.add_argument('--screenshots', action='store_true')
    args = p.parse_args()
    destination = Path(args.output)
    destination.mkdir(parents=True, exist_ok=True)
    results = []
    for scenario in ('unavailable_at_start', 'interrupted_during_send', 'consumer_paused'):
        run_id = scenario + '-' + uuid.uuid4().hex[:6]
        timeline = []
        fault_errors = []

        def capture(label):
            print(json.dumps({'scenario': scenario, 'phase': label, 'utc_epoch': time.time()}), flush=True)
            state = subprocess.run(['docker', '--context', 'desktop-linux', 'inspect', '--format',
                                    '{{.Name}}|{{.State.Status}}', CONTAINER], capture_output=True, text=True, check=True)
            print(state.stdout.strip(), flush=True)
            if args.screenshots:
                subprocess.run(['powershell', '-NoProfile', '-File', 'ingestion/capture_week6.ps1',
                                '-Output', str(destination.parent.parent / 'screenshots' / (run_id + '-' + label + '.png'))], check=True)

        def fault():
            try:
                time.sleep(.1 if scenario == 'unavailable_at_start' else 1.5)
                docker('stop')
                timeline.append({'phase': 'stopped', 'epoch': time.time()})
                try:
                    capture('broker_stopped')
                except Exception:
                    docker('start')
                    raise
                time.sleep(4)
                docker('start')
                timeline.append({'phase': 'restart_requested', 'epoch': time.time()})
                capture('broker_restart')
            except Exception as error:
                fault_errors.append(type(error).__name__)
            finally:
                docker('start')

        config = benchmark_parser().parse_args(['--input', args.input, '--records', '100',
                    '--topic', 'supply_chain_week6_resilience', '--run-id', run_id,
                    '--profile', 'reliability', '--rate', '10' if scenario == 'interrupted_during_send' else '0',
                    '--delivery-timeout', '90', '--consume-timeout', '60',
                    '--consumer-delay', '5' if scenario == 'consumer_paused' else '0',
                    '--output', str(destination / (run_id + '.json'))])
        # For startup outage, stop synchronously immediately before producer construction.
        if scenario == 'unavailable_at_start':
            def startup_fault():
                docker('stop')
                timeline.append({'phase': 'stopped', 'epoch': time.time()})
                capture('broker_stopped')
                def restart():
                    try:
                        time.sleep(4)
                        docker('start')
                        timeline.append({'phase': 'restart_requested', 'epoch': time.time()})
                        capture('broker_restart')
                    except Exception as error:
                        fault_errors.append(type(error).__name__)
                return threading.Thread(target=restart, daemon=True)
            try:
                result = run_benchmark(config, before_produce=startup_fault)
            finally:
                docker('start')
        else:
            try:
                result = run_benchmark(config, fault=fault if scenario == 'interrupted_during_send' else None)
            finally:
                if scenario == 'interrupted_during_send':
                    docker('start')
        capture('completed')
        result.update(scenario=scenario, fault_timeline=timeline, fault_errors=fault_errors)
        if fault_errors:
            result['status'] = 'failed'
        result['recovery_upper_bound_seconds'] = (time.time() - timeline[-1]['epoch']) if timeline else None
        (destination / (run_id + '.json')).write_text(json.dumps(result, indent=2), encoding='utf-8')
        results.append(result)
    (destination.parent / 'resilience_results.json').write_text(json.dumps(results, indent=2), encoding='utf-8')
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(9, 5))
    for result in results:
        ax.plot([x['seconds'] for x in result['lag_samples']], [x['lag'] for x in result['lag_samples']], label=result['scenario'])
    ax.set(xlabel='Secondes depuis le début', ylabel='Lag observé (position du lecteur)')
    ax.legend(); ax.grid(alpha=.3); fig.tight_layout()
    fig.savefig(destination.parent.parent / 'figures/recovery_analysis.png', dpi=160)
    plt.close(fig)
    return int(any(r['status'] != 'passed' for r in results))


if __name__ == '__main__':
    raise SystemExit(main())
