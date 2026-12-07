-- Analytical queries for the Fleet Fuel Efficiency Monitor.
-- Run them with (PowerShell):
--   Get-Content -Raw .\db\analytics.sql | docker exec -i fleet-postgres psql -U fleet -d fleet

\echo '=== Fleet MPG over the last 45 minutes ==='
SELECT window_end,
       ROUND(SUM(distance_miles)::numeric, 3) AS miles,
       ROUND(SUM(fuel_gallons)::numeric, 4) AS gallons,
       ROUND((SUM(distance_miles) / NULLIF(SUM(fuel_gallons), 0))::numeric, 2) AS mpg
FROM fleet_metrics
WHERE window_end > now() - interval '45 minutes'
GROUP BY window_end
ORDER BY window_end;

\echo '=== Latest window per vehicle ==='
SELECT vehicle_id,
       window_end,
       ROUND(mpg::numeric, 2) AS mpg,
       ROUND(avg_speed_mph::numeric, 1) AS avg_mph,
       ROUND(max_speed_mph::numeric, 1) AS max_mph,
       ROUND(distance_miles::numeric, 3) AS miles,
       ROUND(fuel_gallons::numeric, 3) AS gallons,
       ROUND(idle_seconds::numeric, 0) AS idle_seconds,
       speeding_events,
       harsh_brake_events
FROM fleet_latest_metrics
ORDER BY vehicle_id;

\echo '=== Best and worst MPG (vehicles with at least 1 mile) ==='
SELECT vehicle_id,
       ROUND(SUM(distance_miles)::numeric, 2) AS miles,
       ROUND(SUM(fuel_gallons)::numeric, 3) AS gallons,
       ROUND((SUM(distance_miles) / NULLIF(SUM(fuel_gallons), 0))::numeric, 2) AS mpg
FROM fleet_metrics
GROUP BY vehicle_id
HAVING SUM(distance_miles) >= 1
ORDER BY mpg DESC;

\echo '=== Alert summary ==='
SELECT alert_type,
       severity,
       COUNT(*) AS alerts,
       COUNT(DISTINCT vehicle_id) AS vehicles
FROM fleet_alerts
GROUP BY alert_type, severity
ORDER BY alert_type, severity;

\echo '=== Most recent alerts ==='
SELECT vehicle_id, alert_type, severity, message, event_time
FROM fleet_alerts
ORDER BY event_time DESC
LIMIT 15;

\echo '=== Cumulative idling ==='
SELECT vehicle_id,
       ROUND(cumulative_idle_seconds::numeric, 0) AS idle_seconds,
       ROUND((cumulative_idle_seconds / 60.0)::numeric, 2) AS idle_minutes,
       ROUND(cumulative_distance_miles::numeric, 2) AS miles,
       last_window_end
FROM fleet_cumulative_idle;

\echo '=== Speeding and harsh braking by vehicle ==='
SELECT vehicle_id,
       SUM(speeding_events) AS speeding_events,
       SUM(harsh_brake_events) AS harsh_brake_events,
       ROUND(SUM(idle_seconds)::numeric, 0) AS idle_seconds
FROM fleet_metrics
GROUP BY vehicle_id
ORDER BY speeding_events DESC, harsh_brake_events DESC;

\echo '=== Pipeline freshness ==='
SELECT COUNT(*) AS windows,
       COUNT(DISTINCT vehicle_id) AS vehicles,
       MIN(window_start) AS first_window,
       MAX(window_end) AS latest_window,
       ROUND(EXTRACT(EPOCH FROM (now() - MAX(window_end)))::numeric, 0) AS seconds_behind_now
FROM fleet_metrics;

\echo '=== Row counts ==='
SELECT 'fleet_metrics' AS table_name, COUNT(*) FROM fleet_metrics
UNION ALL
SELECT 'fleet_alerts', COUNT(*) FROM fleet_alerts
UNION ALL
SELECT 'fleet_vehicle_state', COUNT(*) FROM fleet_vehicle_state;
