param([switch]$Build, [int]$TimeoutSeconds = 420)
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
Set-Location $root
if ((git branch --show-current) -ne 'integration/week7-final') { throw 'Expected integration/week7-final' }
if (-not (Test-Path -LiteralPath '.env.week7')) {
    $bytes = New-Object byte[] 32
    $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
    try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
    $secret = [Convert]::ToBase64String($bytes)
    [IO.File]::WriteAllText((Join-Path $root '.env.week7'), "WEEK7_DB_PASSWORD=$secret`n", [Text.UTF8Encoding]::new($false))
}
$compose = @('--context','desktop-linux','compose','--env-file','.env.week7','-f','infra/week7/compose.yml')
& docker @compose config --quiet
if ($LASTEXITCODE -ne 0) { throw 'Compose validation failed' }
$argsUp = @('up','-d','--wait','--wait-timeout',"$TimeoutSeconds")
if ($Build) { $argsUp += '--build' }
& docker @compose @argsUp
if ($LASTEXITCODE -ne 0) { throw 'Startup failed; inspect this project logs, preserve volumes' }
& "$PSScriptRoot/check_health.ps1"
