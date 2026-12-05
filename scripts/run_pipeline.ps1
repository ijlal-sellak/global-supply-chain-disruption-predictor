param(
    [Parameter(Mandatory=$true)][string]$RunId,
    [Parameter(Mandatory=$true)][string]$ModelManifest,
    [switch]$Continuous
)
$ErrorActionPreference='Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
$model = Get-Content -Raw $ModelManifest | ConvertFrom-Json
$compose=@('--context','desktop-linux','compose','--env-file','.env.week7','-f','infra/week7/compose.yml')
$submit=@('exec','-T','spark-client','/opt/spark/bin/spark-submit','--master','spark://spark-master:7077','--driver-memory','768m','--executor-memory','768m','--total-executor-cores','1','--conf','spark.driver.host=spark-client','--conf','spark.driver.bindAddress=0.0.0.0','--conf','spark.jars.ivySettings=/workspace/infra/week7/ivysettings.xml','--packages','org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7','integration/streaming_job.py','--run-id',$RunId,'--model',$model.model_path,'--model-version',$model.version,'--evidence',"docs/week7/evidence/$RunId")
if (-not $Continuous) { $submit+='--available-now' }
& docker @compose @submit
if ($LASTEXITCODE -ne 0) { throw 'Streaming failed; preserve checkpoint and inspect evidence' }
