
param(
    [switch]$AllowDisruption
)

$ErrorActionPreference = "Stop"

$Root = (Resolve-Path "$PSScriptRoot\..\..").Path
Set-Location $Root

$Compose = @(
    "compose",
    "--env-file", ".env",
    "-f", "infra/docker-compose.yml"
)

$RunId = [guid]::NewGuid().ToString("N")
$Timestamp = Get-Date -Format "yyyyMMdd_HHmmss"

$OutputDir = Join-Path $Root `
    "docs/week6/member1/results/resilience/$Timestamp"

$Results = @()

$Services = @(
    "namenode", "datanode1", "datanode2",
    "kafka", "spark-master",
    "spark-worker-1", "spark-worker-2", "postgres"
)

# Safety confirmation

if (-not $AllowDisruption) {
    Write-Host "Disruptive tests require -AllowDisruption."
    exit 2
}

$Confirmation = Read-Host "Confirm no active team workloads. Type YES"

if ($Confirmation -cne "YES") {
    Write-Host "Tests cancelled."
    exit 2
}

New-Item -ItemType Directory `
    -Force -Path $OutputDir | Out-Null

# Helpers

function Invoke-Compose {
    param([string[]]$Arguments)

    $Output = docker @Compose @Arguments

    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose command failed: $Arguments"
    }

    return $Output
}

function Get-Spark {
    Invoke-RestMethod `
        -Uri "http://localhost:8080/json/" `
        -TimeoutSec 15
}

function Wait-Workers {
    param([int]$Expected)

    $Deadline = (Get-Date).AddSeconds(180)

    do {
        try {
            $Spark = Get-Spark

            if ($Spark.status -eq "ALIVE" -and
                $Spark.aliveworkers -eq $Expected) {
                return $Spark
            }
        }
        catch {}

        Start-Sleep -Seconds 5

    } while ((Get-Date) -lt $Deadline)

    throw "Expected $Expected active Spark workers"
}

function Assert-Idle {
    $Spark = Get-Spark

    if (@($Spark.activeapps).Count -gt 0 -or
        @($Spark.activedrivers).Count -gt 0) {
        throw "Active Spark workloads detected"
    }
}

function Start-Infrastructure {
    & cmd.exe /c infra\scripts\start.bat

    if ($LASTEXITCODE -ne 0) {
        throw "Infrastructure startup failed"
    }
}

function Test-Scenario {
    param(
        [string]$Id,
        [string]$Name,
        [scriptblock]$Action
    )

    Write-Host ""
    Write-Host "===== $Id - $Name ====="

    $Timer = [Diagnostics.Stopwatch]::StartNew()
    $Status = "PASS"
    $Details = "Validation successful"

    try {
        & $Action
    }
    catch {
        $Status = "FAIL"
        $Details = $_.Exception.Message
    }
    finally {
        $Timer.Stop()
    }

    $script:Results += [PSCustomObject]@{
        Scenario = $Id
        Description = $Name
        Status = $Status
        DurationSeconds = [math]::Round(
            $Timer.Elapsed.TotalSeconds, 2
        )
        Details = $Details
    }

    Write-Host "[$Status] $Id - $Details"

    $script:Results | Export-Csv `
        "$OutputDir/resilience_results.csv" `
        -NoTypeInformation -Encoding UTF8

    if ($Status -eq "FAIL") {
        throw "Scenario $Id failed. Further tests cancelled."
    }
}

# Kafka isolated test topic

$Topic = "supply_chain_resilience_$RunId"
$Message = "WEEK6_KAFKA_$RunId"

function Read-KafkaTest {
    $Messages = Invoke-Compose -Arguments @(
        "exec", "-T", "kafka",
        "kafka-console-consumer.sh",
        "--bootstrap-server", "kafka:9092",
        "--topic", $Topic,
        "--from-beginning",
        "--max-messages", "1",
        "--timeout-ms", "30000"
    )

    if ($Messages -notcontains $Message) {
        throw "Kafka test message missing"
    }

    return $Messages
}

# PostgreSQL isolated test table

$Table = "infra_resilience_week6"

function Invoke-Sql {
    param([string]$Sql)

    $Command = 'psql -v ON_ERROR_STOP=1 -U $POSTGRES_USER -d $POSTGRES_DB -tA'

    $Output = $Sql | docker @Compose exec -T postgres `
        sh -c $Command

    if ($LASTEXITCODE -ne 0) {
        throw "PostgreSQL query failed"
    }

    return $Output
}

function Assert-PostgresTest {
    $Value = Invoke-Sql `
        "SELECT test_id FROM $Table WHERE test_id='$RunId';"

    if (($Value -join "`n").Trim() -ne $RunId) {
        throw "PostgreSQL test record missing"
    }

    return $Value
}

$ExitStatus = 0

try {
    Assert-Idle

    # R01 - Kafka persistence

    Test-Scenario "R01" "Kafka persistence" {

        Invoke-Compose -Arguments @(
            "exec", "-T", "kafka",
            "kafka-topics.sh",
            "--bootstrap-server", "kafka:9092",
            "--create",
            "--topic", $Topic,
            "--partitions", "1",
            "--replication-factor", "1",
            "--config", "retention.ms=86400000"
        )

        $Message | docker @Compose exec -T kafka `
            kafka-console-producer.sh `
            --bootstrap-server kafka:9092 `
            --topic $Topic

        if ($LASTEXITCODE -ne 0) {
            throw "Kafka production failed"
        }

        Read-KafkaTest |
            Set-Content "$OutputDir/kafka_before.txt"

        Invoke-Compose -Arguments @(
            "restart", "--timeout", "60", "kafka"
        )

        Invoke-Compose -Arguments @(
            "up", "-d", "--no-deps",
            "--wait", "--wait-timeout", "300", "kafka"
        )

        Read-KafkaTest |
            Set-Content "$OutputDir/kafka_after.txt"
    }

    # R02 - PostgreSQL persistence

    Test-Scenario "R02" "PostgreSQL persistence" {

        Invoke-Sql @"
CREATE TABLE IF NOT EXISTS $Table (
    test_id VARCHAR(64) PRIMARY KEY
);
INSERT INTO $Table (test_id) VALUES ('$RunId');
"@

        Assert-PostgresTest |
            Set-Content "$OutputDir/postgres_before.txt"

        Invoke-Compose -Arguments @(
            "restart", "--timeout", "60", "postgres"
        )

        Invoke-Compose -Arguments @(
            "up", "-d", "--no-deps",
            "--wait", "--wait-timeout", "300", "postgres"
        )

        Assert-PostgresTest |
            Set-Content "$OutputDir/postgres_after.txt"
    }

    # R03 - Spark worker recovery

    Test-Scenario "R03" "Spark worker recovery" {

        Assert-Idle

        (Wait-Workers 2) | ConvertTo-Json -Depth 10 |
            Set-Content "$OutputDir/spark_before.json"

        try {
            Invoke-Compose -Arguments @(
                "stop", "--timeout", "60",
                "spark-worker-2"
            )

            (Wait-Workers 1) | ConvertTo-Json -Depth 10 |
                Set-Content "$OutputDir/spark_during.json"
        }
        finally {
            Invoke-Compose -Arguments @(
                "up", "-d", "--no-deps", "--no-build",
                "--wait", "--wait-timeout", "300",
                "spark-worker-2"
            )
        }

        (Wait-Workers 2) | ConvertTo-Json -Depth 10 |
            Set-Content "$OutputDir/spark_after.json"
    }

    # R04 - Full shutdown and recovery

    Test-Scenario "R04" "Controlled shutdown and recovery" {

        Assert-Idle

        $HdfsPath = "/week6/resilience/$RunId.txt"

        Invoke-Compose -Arguments @(
            "exec", "-T", "namenode",
            "hdfs", "dfs", "-mkdir", "-p",
            "/week6/resilience"
        )

        $RunId | docker @Compose exec -T namenode `
            hdfs dfs -put - $HdfsPath

        if ($LASTEXITCODE -ne 0) {
            throw "HDFS test write failed"
        }

        try {
            $Timer = [Diagnostics.Stopwatch]::StartNew()

            & cmd.exe /c infra\scripts\stop.bat

            $StopCode = $LASTEXITCODE
            $Timer.Stop()

            "ShutdownSeconds=$($Timer.Elapsed.TotalSeconds)" |
                Set-Content "$OutputDir/shutdown_duration.txt"

            if ($StopCode -ne 0) {
                throw "Shutdown command failed"
            }

            $ExitCodes = foreach ($Service in $Services) {

                $Id = Invoke-Compose -Arguments @(
                    "ps", "-a", "-q", $Service
                )

                if (-not $Id) {
                    throw "Missing container: $Service"
                }

                $State = docker inspect `
                    --format '{{json .State}}' $Id |
                    ConvertFrom-Json

                if ($LASTEXITCODE -ne 0) {
                    throw "Container inspection failed"
                }

                [PSCustomObject]@{
                    Service = $Service
                    Status = $State.Status
                    ExitCode = $State.ExitCode
                    OOMKilled = $State.OOMKilled
                }
            }

            $ExitCodes | Export-Csv `
                "$OutputDir/shutdown_exit_codes.csv" `
                -NoTypeInformation

            $Bad = @(
                $ExitCodes | Where-Object {
                    $_.Status -ne "exited" -or
                    $_.ExitCode -notin @(0, 143) -or
                    $_.OOMKilled
                }
            )

            if ($Bad.Count -gt 0) {
                throw "Unexpected shutdown state detected"
            }
        }
        finally {
            $Timer = [Diagnostics.Stopwatch]::StartNew()

            Start-Infrastructure

            $Timer.Stop()

            "StartupSeconds=$($Timer.Elapsed.TotalSeconds)" |
                Set-Content "$OutputDir/startup_duration.txt"
        }

        Wait-Workers 2 | Out-Null

        $Content = Invoke-Compose -Arguments @(
            "exec", "-T", "namenode",
            "hdfs", "dfs", "-cat", $HdfsPath
        )

        if (($Content -join "`n").Trim() -ne $RunId) {
            throw "HDFS persistence check failed"
        }

        Read-KafkaTest |
            Set-Content "$OutputDir/kafka_after_full_restart.txt"

        Assert-PostgresTest |
            Set-Content "$OutputDir/postgres_after_full_restart.txt"

        Invoke-Compose -Arguments @(
            "exec", "-T", "namenode",
            "hdfs", "dfs", "-rm", "-f", $HdfsPath
        )
    }

    # R05 - Invalid configuration

    Test-Scenario "R05" "Invalid configuration detection" {

        $InvalidEnv = Join-Path $OutputDir "invalid.env"

        Set-Content -Path $InvalidEnv -Value ""

        $Variables = @(
            "POSTGRES_USER",
            "POSTGRES_PASSWORD",
            "POSTGRES_DB"
        )

        $Previous = @{}

        try {
            foreach ($Variable in $Variables) {
                $Previous[$Variable] = `
                    [Environment]::GetEnvironmentVariable(
                        $Variable, "Process"
                    )

                [Environment]::SetEnvironmentVariable(
                    $Variable, $null, "Process"
                )
            }

            $OldPreference = $ErrorActionPreference

            try {
                $ErrorActionPreference = "Continue"

                $Output = docker compose `
                    --env-file $InvalidEnv `
                    -f infra/docker-compose.yml `
                    config --quiet 2>&1

                $Code = $LASTEXITCODE
            }
            finally {
                $ErrorActionPreference = $OldPreference
            }

            $Output |
                Set-Content "$OutputDir/invalid_configuration.txt"

            if ($Code -eq 0) {
                throw "Invalid configuration was accepted"
            }

            if (($Output -join "`n") -notmatch
                'POSTGRES_USER|POSTGRES_PASSWORD|POSTGRES_DB') {
                throw "Unexpected configuration error"
            }
        }
        finally {
            foreach ($Variable in $Variables) {
                [Environment]::SetEnvironmentVariable(
                    $Variable,
                    $Previous[$Variable],
                    "Process"
                )
            }

            Remove-Item $InvalidEnv -Force
        }

        Invoke-Compose -Arguments @("config", "--quiet")
    }

    # Final non-regression test

    & powershell.exe -NoProfile `
        -ExecutionPolicy Bypass `
        -File infra/scripts/smoke_test.ps1

    if ($LASTEXITCODE -ne 0) {
        throw "Final smoke test failed"
    }

    Write-Host "RESILIENCE TEST: PASS" -ForegroundColor Green
}
catch {
    $ExitStatus = 1

    Write-Host "RESILIENCE TEST: FAIL" -ForegroundColor Red
    Write-Host $_.Exception.Message

    try {
        Start-Infrastructure
    }
    catch {
        Write-Host "Automatic recovery failed. Check service status."
    }
}

$Results | Format-Table -AutoSize

Write-Host "Evidence directory: $OutputDir"

exit $ExitStatus
