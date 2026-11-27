"""Check the selected runtime against the immutable prepared Parquet files."""
import json
import platform
from pathlib import Path
from ml.config import session
from ml.data_validation import validate_pair


def main():
    spark = session()
    try:
        assert spark.range(10).count() == 10
        result = dict(spark=spark.version, python=platform.python_version(),
                      java=spark.sparkContext._jvm.java.lang.System.getProperty('java.version'),
                      data=validate_pair(spark.read.parquet('artifacts/processed/train'),
                                         spark.read.parquet('artifacts/processed/test')))
        output = Path('ml/results')
        output.mkdir(exist_ok=True)
        (output / 'runtime_compatibility.json').write_text(json.dumps(result, indent=2), encoding='utf-8')
        print(json.dumps({k: v for k, v in result.items() if k != 'data'}))
        print('Prepared data validation passed')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
