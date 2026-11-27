param([ValidateSet('audit','benchmarks','tests','integration','resilience','results')][string]$Step='audit',
      [string]$DataInput=$env:INGESTION_INPUT,
      [string]$Python='tmp/week5-venv/Scripts/python.exe')
$ErrorActionPreference='Continue'
Set-Location $PSScriptRoot\..
$Host.UI.RawUI.WindowTitle = 'Aya Sdour - Member 2 Week 6 - Live execution'
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD='1'
Write-Host "REAL EXECUTION - $(Get-Date -Format o) - $Step" -ForegroundColor Cyan
git branch --show-current
if ($Step -eq 'audit') {
    git log -3 --oneline
    docker --context desktop-linux ps --filter name=member2-week6
    & tmp/week5-venv/Scripts/python.exe -m pytest tests/test_ingestion_week4.py tests/test_ingestion_week5.py -q
    & $PSScriptRoot\capture_week6.ps1 -Output docs/week6/member2/screenshots/01_audit_baseline.png
} elseif ($Step -eq 'benchmarks') {
    if (-not $DataInput) { throw 'Specify -DataInput prepared/events.csv' }
    & $Python -m ingestion.benchmark_suite --input $DataInput --screenshots
} elseif ($Step -eq 'integration') {
    $env:WEEK6_KAFKA='1'
    & $Python -m pytest tests/test_week6_integration.py -v -s 2>&1 | Tee-Object -FilePath docs/week6/member2/results/integration_tests.txt
    if ($LASTEXITCODE -ne 0) { throw 'Integration tests failed; inspect saved output' }
    & $PSScriptRoot\capture_week6.ps1 -Output docs/week6/member2/screenshots/80_integration_dlq_replay.png
} elseif ($Step -eq 'resilience') {
    & $Python -m ingestion.resilience --execute-isolated-faults --screenshots 2>&1 | Tee-Object -FilePath docs/week6/member2/results/resilience_tests.txt
    if ($LASTEXITCODE -ne 0) { throw 'Resilience failed; inspect saved output' }
    & $PSScriptRoot\capture_week6.ps1 -Output docs/week6/member2/screenshots/85_resilience_summary.png
} elseif ($Step -eq 'results') {
    foreach ($volume in @(1000,10000,50000)) {
        Clear-Host
        Write-Host "LECTURE DES MESURES REELLES - $(Get-Date -Format o)" -ForegroundColor Cyan
        Write-Host "Source: docs/week6/member2/results/benchmark_results.json - Volume: $volume"
        $results = Get-Content docs/week6/member2/results/benchmark_results.json -Raw | ConvertFrom-Json
        $results | Where-Object volume -eq $volume | Select-Object profile,volume,acknowledged,consumed,duplicates,missing,status,@{Name='events_per_second';Expression={[math]::Round($_.throughput_per_second,2)}},@{Name='end_to_end_P95_ms';Expression={[math]::Round($_.end_to_end_latency.p95_ms,2)}} | Format-Table -AutoSize
        & $PSScriptRoot\capture_week6.ps1 -Output "docs/week6/member2/screenshots/results_$volume.png"
    }
} else {
    Remove-Item Env:WEEK6_KAFKA -ErrorAction SilentlyContinue
    & $Python -m pytest -q 2>&1 | Tee-Object -FilePath docs/week6/member2/results/unit_tests.txt
    if ($LASTEXITCODE -ne 0) { throw 'Unit tests failed; inspect saved output' }
    & $PSScriptRoot\capture_week6.ps1 -Output docs/week6/member2/screenshots/99_final_tests.png
}
Write-Host "FINISHED: $(Get-Date -Format o)" -ForegroundColor Cyan
