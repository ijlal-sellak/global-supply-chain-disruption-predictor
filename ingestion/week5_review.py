"""Final non-destructive checks of staged scope and unchanged source hashes."""
import hashlib
import json
from pathlib import Path
import re
import subprocess


def main():
    branch = subprocess.check_output(['git', 'branch', '--show-current'], text=True).strip()
    if branch != 'feature/member2-week5':
        raise RuntimeError('Wrong branch')
    audit = json.loads(Path('docs/week5/evidence/source_audit.json').read_text())
    root = Path(audit['source_root'])
    changed_source = [name for name, digest in audit['source_hashes'].items()
                      if hashlib.sha256((root / name).read_bytes()).hexdigest() != digest]
    staged = subprocess.check_output(['git', 'diff', '--cached', '--name-only', '-z']).decode().split('\0')
    staged = [name for name in staged if name]
    scope_errors, large_files, suspicious = [], [], []
    for name in staged:
        if not name.startswith(('ingestion/', 'docs/week5/', 'tests/test_ingestion_week')):
            scope_errors.append(name)
        path = Path(name)
        if path.stat().st_size > 1024 * 1024:
            large_files.append(name)
        if path.name == '.env' or '/data/' in name or '/raw/' in name:
            suspicious.append(name)
        if path.suffix != '.png':
            content = path.read_text(encoding='utf-8-sig')
            # Basic scan; never print potential matching secret values.
            if re.search(r'-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----|gh[pousr]_[A-Za-z0-9]{30,}|AKIA[A-Z0-9]{16}', content):
                suspicious.append(name)
    subprocess.run(['git', 'diff', '--cached', '--check'], check=True)
    result = dict(branch=branch, source_files_unchanged=not changed_source,
                  changed_source_files=changed_source, staged_files=len(staged),
                  scope_errors=scope_errors, files_over_1mb=large_files,
                  secret_or_raw_data_findings=suspicious, diff_check='passed')
    result['status'] = 'passed' if staged and not any([changed_source, scope_errors, large_files, suspicious]) else 'failed'
    print(json.dumps(result, indent=2))
    return 0 if result['status'] == 'passed' else 1


if __name__ == '__main__':
    raise SystemExit(main())
