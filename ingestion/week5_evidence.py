"""Record actual command output and capture its HTML rendering with Edge."""
import argparse
from datetime import datetime, timezone
import html
import json
import os
from pathlib import Path
import subprocess
import sys
import textwrap


def render(base, result):
    output = result.get('stdout', '')
    try:
        output = json.dumps(json.loads(output), indent=2, ensure_ascii=False)
    except (ValueError, TypeError):
        pass
    content = (json.dumps({k: v for k, v in result.items() if k not in ('stdout', 'stderr')},
                          indent=2, ensure_ascii=False) + '\n\nSTDOUT\n' + output
               + '\nSTDERR\n' + result.get('stderr', ''))
    content = '\n'.join('\n'.join(textwrap.wrap(line, width=115, replace_whitespace=False))
                        if line else '' for line in content.splitlines())
    base.with_suffix('.html').write_text('<!doctype html><meta charset="utf-8"><style>'
        'body{font:17px Consolas,monospace;background:#f4f6fa;color:#172334;padding:30px;}'
        'h1{font:28px Segoe UI}pre{white-space:pre-wrap;overflow-wrap:anywhere;background:white;padding:22px;}'
        '</style><h1>Semaine 5 — ' + html.escape(base.name) + '</h1><p>Sortie réelle de commande — '
        'document de preuve, sans reconstitution du terminal.</p><pre>' + html.escape(content) + '</pre>', encoding='utf-8')


def record(name, command, directory, timeout=60):
    base = Path(directory) / name
    base.parent.mkdir(parents=True, exist_ok=True)
    if base.with_suffix('.json').exists():
        raise FileExistsError('Evidence already exists')
    env = dict(os.environ, PYTEST_DISABLE_PLUGIN_AUTOLOAD='1', PYTHONIOENCODING='utf-8')
    try:
        proc = subprocess.run(command, capture_output=True, text=True, encoding='utf-8', errors='replace',
                              timeout=timeout, env=env)
        result = dict(exit_code=proc.returncode, stdout=proc.stdout, stderr=proc.stderr)
    except subprocess.TimeoutExpired as error:
        def decode(value):
            return value.decode('utf-8', errors='replace') if isinstance(value, bytes) else value or ''
        result = dict(exit_code=None, timeout_seconds=timeout, stdout=decode(error.stdout), stderr=decode(error.stderr))
    result.update(command=command, captured_utc=datetime.now(timezone.utc).isoformat())
    base.with_suffix('.json').write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding='utf-8')
    # Capture the rendered evidence document, not an imitation terminal or desktop.
    render(base, result)
    print(json.dumps(dict(name=name, **result), ensure_ascii=False))
    return result


def capture(directory):
    edge = Path('C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe')
    if not edge.exists():
        raise FileNotFoundError('Edge is not installed')
    for source in sorted(Path(directory).glob('*.html')):
        target = source.with_suffix('.png').resolve()
        if target.exists():
            continue
        lines = len(source.read_text(encoding='utf-8').splitlines())
        height = min(14000, max(900, lines * 25 + 230))
        command = [str(edge), '--headless', '--disable-gpu', '--no-first-run', '--hide-scrollbars',
                   '--user-data-dir=' + str(Path('tmp/week5-edge').resolve()),
                   f'--window-size=1600,{height}', '--screenshot=' + str(target), source.resolve().as_uri()]
        subprocess.run(command, check=True, capture_output=True, timeout=45)
        if not target.exists():
            raise RuntimeError('Browser did not create screenshot')
        print(str(target))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory', default='docs/week5/evidence')
    parser.add_argument('--capture', action='store_true')
    parser.add_argument('--render', action='store_true')
    parser.add_argument('--name')
    parser.add_argument('--timeout', type=float, default=60)
    parser.add_argument('command', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.render:
        for path in sorted(Path(args.directory).glob('[0-9][0-9]_*.json')):
            render(path, json.loads(path.read_text(encoding='utf-8')))
    elif args.capture:
        capture(args.directory)
    else:
        command = args.command[1:] if args.command[:1] == ['--'] else args.command
        if not args.name or not command:
            parser.error('--name and a command are required')
        record(args.name, command, args.directory, args.timeout)


if __name__ == '__main__':
    main()
