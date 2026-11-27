"""Read-only audit of tracked Hadoop metadata checksums and omitted learned data."""
import argparse
import json
import struct
import zlib
from pathlib import Path


def audit(path):
    root = Path(path)
    rows = []
    for source in sorted(root.rglob('part-*.txt')):
        checksum = source.parent / ('.' + source.name + '.crc')
        if not checksum.exists():
            continue
        data, stored = source.read_bytes(), checksum.read_bytes()
        if stored[:4] != b'crc\x00' or len(stored) < 8:
            raise ValueError(f'Unsupported checksum format: {checksum}')
        block = struct.unpack('>I', stored[4:8])[0]
        if not block:
            raise ValueError('Invalid checksum block size')

        def matches(payload):
            actual = b''.join(struct.pack('>I', zlib.crc32(payload[i:i + block]))
                              for i in range(0, len(payload), block))
            return actual == stored[8:]

        rows.append(dict(path=str(source), crlf_count=data.count(b'\r\n'),
                         checksum_matches=matches(data),
                         lf_normalized_checksum_matches=matches(data.replace(b'\r\n', b'\n'))))
    missing = [str(p / 'data') for p in sorted((root / 'stages').iterdir())
               if 'VectorAssembler' not in p.name and not (p / 'data').exists()]
    return dict(metadata_checksums=rows, missing_learned_data=missing, modified_files=0,
                remedy='Obtain a complete original binary archive of the fitted pipeline. Preserve metadata bytes and data folders; do not refit.')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--pipeline', default='artifacts/processed/pipeline_features_model')
    parser.add_argument('--output', default='ml/results/preprocessing_integrity.json')
    args = parser.parse_args()
    result = audit(args.pipeline)
    Path(args.output).write_text(json.dumps(result, indent=2), encoding='utf-8')
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
