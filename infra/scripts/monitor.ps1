
param(
    [int]$Samples = 3,
    [int]$IntervalSeconds = 10
)

$ErrorActionPreference = "Stop"

$Root = (Resolve-Path "$PSScriptRoot\..\..").Path
Set-Location $Root

$Compose = @(
    "compose",
    "--env-file", ".env",
    "-f", "infra/docker-compose.yml"
)

$Timestamp = Get-Date -Format "yyyyMMdd_HHmmss"

$OutputDir = Join-Path $Root `
    "docs/week6/member1/results/monitoring/$Timestamp"

New-Item -ItemType Directory -Force `
    -Path $OutputDir | Out-Null

$Metrics = @()

Write-Host "======================================"
Write-Host "SUPPLY CHAIN - WEEK 6 MONITORING"
Write-Host "======================================"
Write-Host "Date: $(Get-Date)"
Write-Host "Samples: $Samples"
Write-Host "Interval: $IntervalSeconds seconds"

if ($Samples -lt 1 -or $IntervalSeconds -lt 1) {
    throw "Invalid monitoring parameters"
}

# 1. Service status

Write-Host ""
Write-Host "[1/5] Collecting service status..."

$Status = docker @Compose ps -a

if ($LASTEXITCODE -ne 0) {
    throw "Unable to collect service status"
}

$Status | Tee-Object `
    -FilePath "$OutputDir/services_status.txt"

# 2. Resource monitoring

Write-Host ""
Write-Host "[2/5] Collecting resource metrics..."

$Ids = @(docker @Compose ps -q)

if ($LASTEXITCODE -ne 0 -or $Ids.Count -eq 0) {
    throw "No running containers found"
}

for ($i = 1; $i -le $Samples; $i++) {

    Write-Host "Sample $i/$Samples"

    $Raw = docker stats --no-stream `
        --format '{{json .}}' @Ids

    if ($LASTEXITCODE -ne 0) {
        throw "Docker stats failed"
    }

    foreach ($Line in $Raw) {

        $Item = $Line | ConvertFrom-Json

        $Metrics += [PSCustomObject]@{
            Timestamp = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
            Sample = $i
            Container = $Item.Name
            CPU = $Item.CPUPerc
            MemoryUsage = $Item.MemUsage
            MemoryPercent = $Item.MemPerc
            NetworkIO = $Item.NetIO
            BlockIO = $Item.BlockIO
            PIDs = $Item.PIDs
        }
    }

    if ($i -lt $Samples) {
        Start-Sleep -Seconds $IntervalSeconds
    }
}

$Metrics | Export-Csv `
    -Path "$OutputDir/resource_metrics.csv" `
    -NoTypeInformation -Encoding UTF8

$Metrics | Format-Table `
    Sample, Container, CPU, MemoryUsage, MemoryPercent `
    -AutoSize

# 3. Docker disk usage

Write-Host ""
Write-Host "[3/5] Collecting disk usage..."

$Disk = docker system df

if ($LASTEXITCODE -ne 0) {
    throw "Disk usage collection failed"
}

$Disk | Tee-Object `
    -FilePath "$OutputDir/disk_usage.txt"

# 4. Spark cluster status

Write-Host ""
Write-Host "[4/5] Collecting Spark cluster status..."

$Spark = Invoke-RestMethod `
    -Uri "http://localhost:8080/json/" `
    -TimeoutSec 15

$Spark | ConvertTo-Json -Depth 15 |
    Out-File "$OutputDir/spark_status.json" `
    -Encoding UTF8

Write-Host "Spark status: $($Spark.status)"
Write-Host "Alive workers: $($Spark.aliveworkers)"
Write-Host "Total cores: $($Spark.cores)"
Write-Host "Total memory: $($Spark.memory) MiB"

# 5. Container logs

Write-Host ""
Write-Host "[5/5] Collecting recent container logs..."

$Services = @(
    "namenode",
    "datanode1",
    "datanode2",
    "kafka",
    "spark-master",
    "spark-worker-1",
    "spark-worker-2",
    "postgres"
)

foreach ($Service in $Services) {

    $Log = docker @Compose logs `
        --no-color --timestamps --tail 100 $Service 2>&1

    $ExitCode = $LASTEXITCODE

    $Log | Out-File `
        "$OutputDir/$Service.log" `
        -Encoding UTF8

    if ($ExitCode -ne 0) {
        throw "Log collection failed for $Service"
    }
}

# Extract potential warnings and errors

Get-ChildItem $OutputDir -Filter "*.log" |
    Select-String -Pattern "ERROR|FATAL|Exception|WARN" |
    Out-File "$OutputDir/warnings_errors.txt" `
    -Encoding UTF8

# Final summary

$Summary = @"
SUPPLY CHAIN - WEEK 6 MONITORING

Date: $(Get-Date)
Running containers: $($Ids.Count)
Samples: $Samples
Metric records: $($Metrics.Count)
Spark status: $($Spark.status)
Alive Spark workers: $($Spark.aliveworkers)
Spark cores: $($Spark.cores)
Spark memory: $($Spark.memory) MiB

Monitoring collection: PASS
"@

$Summary | Tee-Object `
    -FilePath "$OutputDir/monitoring_summary.txt"

Write-Host ""
Write-Host "MONITORING COLLECTION: PASS" `
    -ForegroundColor Green

Write-Host "Results saved in:"
Write-Host $OutputDir

exit 0
