param([string]$SparkHome='C:\spark', [string]$JavaHome='C:\Program Files\jdk-21',
      [string]$Python='tmp/week5-venv/Scripts/python.exe',
      [string]$DataInput='ingestion/fixtures/week5/valid_100.jsonl')
$ErrorActionPreference='Continue'
Set-Location $PSScriptRoot\..
$env:SPARK_HOME=$SparkHome
$env:JAVA_HOME=$JavaHome
$env:SPARK_LOCAL_IP='127.0.0.1'
$env:PYSPARK_PYTHON=(Resolve-Path $Python).Path
$env:PYSPARK_DRIVER_PYTHON=$env:PYSPARK_PYTHON
$py4j = Get-ChildItem -LiteralPath "$SparkHome\python\lib" -Filter 'py4j-*-src.zip' | Select-Object -First 1
$env:PYTHONPATH="$SparkHome\python;$($py4j.FullName);$((Get-Location).Path)"
$env:PYSPARK_SUBMIT_ARGS='--master local[2] --driver-memory 1g pyspark-shell'
& $Python -m ingestion.contract_week6 --runtime --input $DataInput --output docs/week6/member2/results/spark_runtime_contract.json
exit $LASTEXITCODE
