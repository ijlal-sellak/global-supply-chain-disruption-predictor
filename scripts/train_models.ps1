param([string]$Version = ('week7-' + (Get-Date -Format 'yyyyMMdd-HHmmss')), [int]$MaxOrders = 0)
$ErrorActionPreference='Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
$compose=@('--context','desktop-linux','compose','--env-file','.env.week7','-f','infra/week7/compose.yml')
& docker @compose exec -T spark-client /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 768m --executor-memory 768m --total-executor-cores 1 --conf spark.driver.host=spark-client --conf spark.driver.bindAddress=0.0.0.0 integration/train_models.py --input ingestion/data/processed/events.csv --output "tmp/week7/models/$Version" --version $Version --max-orders $MaxOrders
if ($LASTEXITCODE -ne 0) { throw 'Training failed; existing model outputs preserved' }
Write-Output "MODEL_MANIFEST=tmp/week7/models/$Version/manifest.json"
