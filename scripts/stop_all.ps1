$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
# Stop only this named Compose project; no volume removal or global Docker action.
docker --context desktop-linux compose --env-file .env.week7 -f infra/week7/compose.yml stop
if ($LASTEXITCODE -ne 0) { throw 'Project stop failed' }
