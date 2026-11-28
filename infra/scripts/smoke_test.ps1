
$ErrorActionPreference = "Stop"

$Root = (Resolve-Path "$PSScriptRoot\..\..").Path
Set-Location $Root

$Compose = @(
    "compose",
    "--env-file", ".env",
    "-f", "infra/docker-compose.yml"
)

$Results = @()

# ==========================================
# TEST FUNCTION
# ==========================================

function Test-Component {
    param(
        [string]$Name,
        [scriptblock]$Action
    )

    try {
        & $Action

        Write-Host "[PASS] $Name" -ForegroundColor Green

        $script:Results += [PSCustomObject]@{
            Component = $Name
            Status = "PASS"
        }
    }
    catch {
        Write-Host "[FAIL] $Name : $_" -ForegroundColor Red

        $script:Results += [PSCustomObject]@{
            Component = $Name
            Status = "FAIL"
        }
    }
}

Write-Host "======================================"
Write-Host "SUPPLY CHAIN - WEEK 6 SMOKE TEST V2"
Write-Host "Autonomous infrastructure validation"
Write-Host "Date: $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')"
Write-Host "======================================"

# ==========================================
# TEST 1 - Docker Compose configuration
# ==========================================

Test-Component "Docker Compose configuration" {

    docker @Compose config --quiet

    if ($LASTEXITCODE -ne 0) {
        throw "Invalid Docker Compose configuration"
    }
}

# ==========================================
# TEST 2 - Container health
# ==========================================

Test-Component "Eight healthy containers" {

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

        $Id = docker @Compose ps -q $Service

        if ($LASTEXITCODE -ne 0 -or -not $Id) {
            throw "$Service unavailable"
        }

        $Health = docker inspect `
            --format '{{.State.Health.Status}}' $Id

        if ($LASTEXITCODE -ne 0 -or $Health -ne "healthy") {
            throw "$Service health: $Health"
        }
    }
}

# ==========================================
# TEST 3 - HDFS cluster
# ==========================================

Test-Component "HDFS two live DataNodes" {

    $Report = docker @Compose exec -T namenode `
        hdfs dfsadmin -report

    if ($LASTEXITCODE -ne 0) {
        throw "HDFS report failed"
    }

    if (($Report -join "`n") -notmatch 'Live datanodes\s*\(2\)') {
        throw "Expected two live DataNodes"
    }
}

# ==========================================
# TEST 4 - Autonomous HDFS write/read
# ==========================================

Test-Component "HDFS write and read" {

    $TestId = [guid]::NewGuid().ToString("N")
    $TestPath = "/week6/smoke/$TestId.txt"
    $Expected = "WEEK6_HDFS_SMOKE_$TestId"

    docker @Compose exec -T namenode `
        hdfs dfs -mkdir -p /week6/smoke

    if ($LASTEXITCODE -ne 0) {
        throw "HDFS directory creation failed"
    }

    try {

        $Expected | docker @Compose exec -T namenode `
            hdfs dfs -put - $TestPath

        if ($LASTEXITCODE -ne 0) {
            throw "HDFS write failed"
        }

        $Content = docker @Compose exec -T namenode `
            hdfs dfs -cat $TestPath

        if ($LASTEXITCODE -ne 0) {
            throw "HDFS read failed"
        }

        if (($Content -join "`n").Trim() -ne $Expected) {
            throw "HDFS content mismatch"
        }

        Write-Host "HDFS content verified: $TestId"

    }
    finally {

        docker @Compose exec -T namenode `
            hdfs dfs -rm -f $TestPath

        if ($LASTEXITCODE -ne 0) {
            throw "HDFS cleanup failed"
        }
    }
}

# ==========================================
# TEST 5 - Kafka initialization
# ==========================================

Test-Component "Kafka broker and topic initialization" {

    $Topic = "supply_chain_week6_smoke"

    docker @Compose exec -T kafka `
        kafka-broker-api-versions.sh `
        --bootstrap-server kafka:9092 | Out-Null

    if ($LASTEXITCODE -ne 0) {
        throw "Kafka broker unavailable"
    }

    docker @Compose exec -T kafka `
        kafka-topics.sh `
        --bootstrap-server kafka:9092 `
        --create `
        --if-not-exists `
        --topic $Topic `
        --partitions 1 `
        --replication-factor 1 `
        --config retention.ms=86400000

    if ($LASTEXITCODE -ne 0) {
        throw "Kafka topic initialization failed"
    }

    $Topics = docker @Compose exec -T kafka `
        kafka-topics.sh `
        --bootstrap-server kafka:9092 `
        --list

    if ($LASTEXITCODE -ne 0) {
        throw "Kafka topic listing failed"
    }

    if ($Topics -notcontains $Topic) {
        throw "Kafka smoke topic unavailable"
    }

    Write-Host "Kafka topic verified: $Topic"
}

# ==========================================
# TEST 6 - Spark cluster
# ==========================================

Test-Component "Spark Master and two ALIVE workers" {

    $Spark = Invoke-RestMethod `
        -Uri "http://localhost:8080/json/" `
        -TimeoutSec 15

    $Alive = @(
        $Spark.workers |
        Where-Object { $_.state -eq "ALIVE" }
    )

    if ($Spark.status -ne "ALIVE" -or $Alive.Count -ne 2) {
        throw "Spark cluster not fully available"
    }

    Write-Host "Spark workers: $($Alive.Count)"
    Write-Host "Spark cores: $($Spark.cores)"
    Write-Host "Spark memory: $($Spark.memory) MiB"
}

# ==========================================
# TEST 7 - PostgreSQL
# ==========================================

Test-Component "PostgreSQL SQL query" {

    $Query = 'psql -U $POSTGRES_USER -d $POSTGRES_DB -tAc ''SELECT 1'''

    $Value = docker @Compose exec -T postgres sh -c $Query

    $ExitCode = $LASTEXITCODE
    $ActualValue = ($Value -join "`n").Trim()

    if ($ExitCode -ne 0) {
        throw "PostgreSQL command failed"
    }

    if ($ActualValue -ne "1") {
        throw "Unexpected PostgreSQL response: $ActualValue"
    }

    Write-Host "PostgreSQL response: [$ActualValue]"
    Write-Host "PostgreSQL exit code: $ExitCode"
}

# ==========================================
# TEST 8 - Internal network connectivity
# ==========================================

Test-Component "Spark to Kafka and PostgreSQL connectivity" {

    docker @Compose exec -T spark-master python -c `
        "import socket; socket.create_connection(('kafka',9092),5).close(); socket.create_connection(('postgres',5432),5).close()"

    if ($LASTEXITCODE -ne 0) {
        throw "Internal network connectivity failed"
    }
}

# ==========================================
# FINAL REPORT
# ==========================================

Write-Host ""
Write-Host "========== FINAL RESULTS =========="

$Results | Format-Table -AutoSize

$Passed = @(
    $Results | Where-Object {$_.Status -eq "PASS"}
).Count

$Failed = @(
    $Results | Where-Object {$_.Status -eq "FAIL"}
).Count

$OutputDir = Join-Path $Root "docs/week6/member1/results"

New-Item -ItemType Directory `
    -Force -Path $OutputDir | Out-Null

$Results | Export-Csv `
    -Path "$OutputDir/smoke_test_v2_results.csv" `
    -NoTypeInformation `
    -Encoding UTF8

Write-Host ""
Write-Host "Passed: $Passed"
Write-Host "Failed: $Failed"

if ($Failed -gt 0) {

    Write-Host "SMOKE TEST: FAIL" -ForegroundColor Red

    exit 1
}

Write-Host "SMOKE TEST: PASS" -ForegroundColor Green

exit 0
