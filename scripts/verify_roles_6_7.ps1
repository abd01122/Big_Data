# QA smoke test for roles 6 (alerts/idle) and 7 (dashboard/QA).
# Run from anywhere:
#   powershell -ExecutionPolicy Bypass -File .\scripts\verify_roles_6_7.ps1
#
# It does not modify the teammate's Spark job, NiFi flow, simulator or compose.
param(
    [string]$PostgresDb = "fleet",
    [string]$DashboardUrl = "http://localhost:8502",
    [string]$AlertsContainer = "fleet-spark-alerts"
)

$ErrorActionPreference = "Continue"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

function Section($title) {
    Write-Host ""
    Write-Host "=== $title ===" -ForegroundColor Cyan
}
function Pass($message) { Write-Host "[PASS] $message" -ForegroundColor Green }
function Warn($message) { Write-Host "[WAIT] $message" -ForegroundColor Yellow }
function Fail($message) { Write-Host "[FAIL] $message" -ForegroundColor Red }

$settings = @{}
if (Test-Path ".env") {
    Get-Content ".env" | ForEach-Object {
        if ($_ -match "^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$") {
            $settings[$matches[1]] = $matches[2].Trim()
        }
    }
}
$pgUser = if ($settings.ContainsKey("POSTGRES_USER")) { $settings["POSTGRES_USER"] } else { "fleet" }
if ($settings.ContainsKey("POSTGRES_DB") -and $PostgresDb -eq "fleet") {
    $PostgresDb = $settings["POSTGRES_DB"]
}

function Scalar($sql) {
    $value = docker exec fleet-postgres psql -U $pgUser -d $PostgresDb -t -A -c $sql 2>$null
    if ($LASTEXITCODE -ne 0) { return $null }
    return ($value | Out-String).Trim()
}

Section "Containers"
docker ps --format "table {{.Names}}\t{{.Status}}" | Select-String -Pattern "fleet-"
$alertsRunning = docker ps --format "{{.Names}}" | Select-String -Pattern "^$AlertsContainer$"
if ($alertsRunning) { Pass "$AlertsContainer is running" }
else { Warn "$AlertsContainer is not running (start docker-compose.roles.yml)" }
$dashboardRunning = docker ps --format "{{.Names}}" | Select-String -Pattern "^fleet-dashboard-roles$"
if ($dashboardRunning) { Pass "fleet-dashboard-roles is running" }
else { Warn "fleet-dashboard-roles is not running" }

Section "Kafka topics"
$topics = docker exec fleet-kafka /opt/kafka/bin/kafka-topics.sh `
    --bootstrap-server localhost:9092 --list 2>$null
if ($LASTEXITCODE -eq 0) {
    foreach ($topic in @("raw-fleet-telematics", "clean-fleet-telematics", "dlq-fleet-telematics", "fleet-alerts")) {
        if ($topics -contains $topic) { Pass "topic $topic" }
        else { Warn "topic $topic is missing (role 3/4 setup)" }
    }
} else {
    Fail "Kafka is not reachable"
}

Section "Role 6 Spark alerts job"
$logs = docker logs --tail 80 $AlertsContainer 2>&1
if ($LASTEXITCODE -eq 0) {
    if ($logs | Select-String -Pattern "Alerts query started") {
        Pass "alerts query started"
    } else {
        Warn "alerts job has not logged its startup line yet"
    }
    $batches = $logs | Select-String -Pattern "\[alerts\] batch"
    if ($batches) {
        Pass "alerts job is writing micro-batches"
        $batches | Select-Object -Last 3 | ForEach-Object { Write-Host $_.Line }
    } else {
        Warn "no completed alerts batch in the last 80 log lines"
    }
} else {
    Warn "container $AlertsContainer not found"
}

Section "PostgreSQL role-6 output (database: $PostgresDb)"
$metricCount = Scalar "SELECT COUNT(*) FROM fleet_metrics;"
if ($null -ne $metricCount) {
    Write-Host "fleet_metrics rows: $metricCount"
    if ([int]$metricCount -gt 0) { Pass "metrics present" } else { Warn "waiting for the first window" }

    $alertCount = Scalar "SELECT COUNT(*) FROM fleet_alerts;"
    Write-Host "fleet_alerts rows: $alertCount"
    if ([int]$alertCount -gt 0) { Pass "alerts present" } else { Warn "no alerts yet" }

    $stateCount = Scalar "SELECT COUNT(*) FROM fleet_vehicle_state;"
    Write-Host "fleet_vehicle_state rows: $stateCount"

    Write-Host "Alert types:"
    docker exec fleet-postgres psql -U $pgUser -d $PostgresDb -c `
        "SELECT alert_type, severity, COUNT(*) AS alerts FROM fleet_alerts GROUP BY alert_type, severity ORDER BY alert_type, severity;" 2>$null

    Write-Host "Latest windows with idle/speeding/braking counts:"
    docker exec fleet-postgres psql -U $pgUser -d $PostgresDb -c `
        "SELECT vehicle_id, window_end, ROUND(idle_seconds::numeric,0) AS idle_s, speeding_events, harsh_brake_events, ROUND(cumulative_idle_seconds::numeric,0) AS cumulative_idle_s FROM fleet_metrics ORDER BY window_end DESC LIMIT 8;" 2>$null

    $idleVehicles = Scalar "SELECT COUNT(*) FROM fleet_vehicle_state WHERE cumulative_idle_seconds > 0;"
    Write-Host "vehicles with cumulative idle > 0: $idleVehicles"
    if ([int]$idleVehicles -gt 0) { Pass "cumulative idle is being maintained" }
    else { Warn "cumulative idle is still zero" }
} else {
    Fail "PostgreSQL database $PostgresDb is not reachable"
}

Section "Role 7 dashboard"
try {
    $health = Invoke-RestMethod -Uri "$DashboardUrl/_stcore/health" -TimeoutSec 10
    if ($health -eq "ok") { Pass "dashboard responds on $DashboardUrl" }
    else { Warn "dashboard returned: $health" }
} catch {
    Warn "dashboard is not reachable yet ($DashboardUrl)"
}

Write-Host ""
Write-Host "Role 6/7 verification finished." -ForegroundColor Cyan
