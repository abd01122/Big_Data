# Start the role-6/7 add-on against the already-running main stack.
#
#   powershell -ExecutionPolicy Bypass -File .\scripts\start_roles_6_7.ps1
#
# The script reads the real Postgres user/database/password and Docker network
# from the running fleet-postgres container. That keeps the add-on working when
# the main stack was started with a non-default password, without editing the
# teammate's docker-compose.yml or creating a conflicting .env file.
param(
    [string]$PostgresContainer = "fleet-postgres",
    [string]$KafkaContainer = "fleet-kafka",
    [string]$PostgresDb,
    [switch]$SkipBuild,
    [switch]$DryRun
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

function Get-ContainerEnv {
    param([string]$Container, [string]$Name)
    $lines = docker inspect $Container --format '{{range .Config.Env}}{{println .}}{{end}}' 2>$null
    if ($LASTEXITCODE -ne 0) {
        throw "Cannot inspect container '$Container'. Is the main stack running?"
    }
    foreach ($line in $lines) {
        $index = $line.IndexOf("=")
        if ($index -gt 0 -and $line.Substring(0, $index) -eq $Name) {
            return $line.Substring($index + 1)
        }
    }
    return $null
}

function Assert-Running {
    param([string]$Container)
    $running = (docker inspect $Container --format '{{.State.Running}}' 2>$null | Out-String).Trim()
    if ($running -ne "true") {
        throw "Container '$Container' is not running. Start the main stack first."
    }
}

Assert-Running $PostgresContainer
Assert-Running $KafkaContainer

$db = Get-ContainerEnv $PostgresContainer "POSTGRES_DB"
$user = Get-ContainerEnv $PostgresContainer "POSTGRES_USER"
$password = Get-ContainerEnv $PostgresContainer "POSTGRES_PASSWORD"
if ($PostgresDb) { $db = $PostgresDb }
if (-not $db) { $db = "fleet" }
if (-not $user) { $user = "fleet" }
if (-not $password) {
    throw "Could not read POSTGRES_PASSWORD from '$PostgresContainer'."
}

$networks = docker inspect $PostgresContainer --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{println}}{{end}}'
$network = ($networks | Where-Object { $_ -match "fleet" } | Select-Object -First 1)
if (-not $network) { $network = ($networks | Select-Object -First 1) }
if (-not $network) {
    throw "Could not determine the Docker network of '$PostgresContainer'."
}
$network = $network.Trim()

$env:POSTGRES_DB = $db
$env:POSTGRES_USER = $user
$env:POSTGRES_PASSWORD = $password
$env:FLEET_NETWORK = $network

Write-Host "Using database '$db' as user '$user' on network '$network'." -ForegroundColor Cyan

if ($DryRun) {
    Write-Host "Dry run only; the add-on was not started." -ForegroundColor Yellow
    Write-Host "Compose would run: docker compose -f docker-compose.roles.yml up -d$(if (-not $SkipBuild) { ' --build' })"
    return
}

$arguments = @("-f", "docker-compose.roles.yml", "up", "-d")
if (-not $SkipBuild) { $arguments += "--build" }
docker compose @arguments
if ($LASTEXITCODE -ne 0) {
    throw "docker compose failed. Check the build output above."
}

Write-Host ""
Write-Host "Alerts and dashboard are starting:" -ForegroundColor Green
Write-Host "  Dashboard:       http://localhost:8502"
Write-Host "  Alerts Spark UI: http://localhost:8082"
Write-Host ""
Write-Host "Follow alerts logs with:"
Write-Host "  docker logs -f fleet-spark-alerts"
Write-Host ""
docker compose -f docker-compose.roles.yml ps
