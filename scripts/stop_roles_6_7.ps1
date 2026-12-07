# Stop the role-6/7 add-on. The main stack is not touched.
#
#   powershell -ExecutionPolicy Bypass -File .\scripts\stop_roles_6_7.ps1
#
# Add -RemoveCheckpoints to also delete the alerts checkpoint volume.
param(
    [switch]$RemoveCheckpoints
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

$arguments = @("-f", "docker-compose.roles.yml", "down")
if ($RemoveCheckpoints) { $arguments += "-v" }

docker compose @arguments
if ($LASTEXITCODE -ne 0) {
    throw "docker compose down failed."
}

Write-Host "Role 6/7 add-on stopped. The main stack is still running." -ForegroundColor Green
