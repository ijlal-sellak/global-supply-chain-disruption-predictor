import json
from pathlib import Path
import numpy, pandas, pyarrow, pyspark, psycopg2
from pyspark.ml.functions import vector_to_array
from ingestion.contract import validate_event
value=json.loads(Path("ingestion/fixtures/week5/valid_100.jsonl").read_text().splitlines()[0])
validate_event(value)
print(json.dumps(dict(status="passed",spark=pyspark.__version__,numpy=numpy.__version__,pandas=pandas.__version__,pyarrow=pyarrow.__version__,contract_valid=True)))
