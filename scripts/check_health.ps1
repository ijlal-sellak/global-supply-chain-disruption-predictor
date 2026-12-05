$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
$compose = @('--context','desktop-linux','compose','--env-file','.env.week7','-f','infra/week7/compose.yml')
$lines = & docker @compose ps --format json
if ($LASTEXITCODE -ne 0) { throw 'Cannot read project status' }
$items = @($lines | ForEach-Object { $_ | ConvertFrom-Json })
$required = @('kafka','namenode','datanode','postgres','spark-master','spark-worker','spark-client','dashboard')
foreach ($service in $required) {
    $item = $items | Where-Object { $_.Service -eq $service }
    if (-not $item -or $item.State -ne 'running' -or $item.Health -ne 'healthy') { throw "Service not healthy: $service" }
}
$hdfs = & docker @compose exec -T namenode hdfs dfsadmin -report
Write-Output $hdfs
if ($LASTEXITCODE -ne 0) { throw 'HDFS report failed' }
if (($hdfs -join "`n") -notmatch 'Live datanodes \([1-9][0-9]*\)') { throw 'No live HDFS DataNode registered' }
& docker @compose exec -T postgres psql -U supply_user -d supply_chain_db -c 'SELECT count(*) FROM prediction_events;'
if ($LASTEXITCODE -ne 0) { throw 'Database schema check failed' }
$master = Invoke-RestMethod 'http://127.0.0.1:18080/json/'
if (-not @($master.workers | Where-Object { $_.state -eq 'ALIVE' }).Count) { throw 'No live Spark worker' }
Write-Output 'PASS: services healthy, HDFS queried, schema queried, Spark worker registered'
