"""Live fleet dashboard reading from PostgreSQL.

Run locally:
    streamlit run dashboard/app.py

Or through the role-7 add-on Compose file:
    http://localhost:8502
"""
import os

import pandas as pd
import psycopg2
import streamlit as st

PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB = os.getenv("POSTGRES_DB", "fleet")
PG_USER = os.getenv("POSTGRES_USER", "fleet")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "fleetpass")

st.set_page_config(
    page_title="Fleet Fuel Efficiency Monitor",
    page_icon="🚚",
    layout="wide",
)

st.markdown(
    """
    <style>
      .block-container { padding-top: 1.4rem; padding-bottom: 2rem; }
      div[data-testid="stMetric"] {
          background: linear-gradient(145deg, #111827 0%, #1f2937 100%);
          border: 1px solid #374151;
          border-radius: 14px;
          padding: 16px 18px;
      }
      div[data-testid="stMetric"] label { color: #9ca3af; }
      div[data-testid="stMetricValue"] { color: #f9fafb; }
      div[data-testid="stMetricDelta"] { font-size: 0.85rem; }
      .fleet-subtitle { color: #9ca3af; margin-top: -0.6rem; margin-bottom: 1.2rem; }
      .pipeline-chip {
          display: inline-block; padding: 4px 12px; border-radius: 999px;
          background: #052e16; color: #86efac; border: 1px solid #166534;
          font-size: 0.8rem; font-weight: 600; margin-right: 6px;
      }
    </style>
    """,
    unsafe_allow_html=True,
)


def connect():
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
        connect_timeout=5,
        options="-c statement_timeout=10000",
    )


def query_df(sql, params=None):
    conn = connect()
    try:
        return pd.read_sql_query(sql, conn, params=params)
    finally:
        conn.close()


def scalar(sql):
    frame = query_df(sql)
    if frame.empty:
        return None
    return frame.iloc[0, 0]


@st.fragment(run_every=5)
def render():
    try:
        kpis = query_df(
            """
            SELECT
                COUNT(DISTINCT vehicle_id) AS vehicles,
                COALESCE(SUM(distance_miles), 0) AS miles,
                COALESCE(SUM(fuel_gallons), 0) AS gallons,
                CASE WHEN SUM(fuel_gallons) > 0
                     THEN SUM(distance_miles) / SUM(fuel_gallons) END AS mpg
            FROM fleet_metrics
            WHERE window_end > now() - interval '15 minutes'
            """
        ).iloc[0]

        latest = query_df(
            """
            SELECT vehicle_id, window_start, window_end, distance_miles,
                   fuel_gallons, mpg, avg_speed_mph, max_speed_mph,
                   idle_seconds, cumulative_idle_seconds,
                   speeding_events, harsh_brake_events
            FROM fleet_latest_metrics
            ORDER BY vehicle_id
            """
        )

        alerts = query_df(
            """
            SELECT vehicle_id, alert_type, severity, speed_mph, mpg,
                   idle_seconds, message, event_time
            FROM fleet_alerts
            ORDER BY event_time DESC
            LIMIT 100
            """
        )

        recent_alerts = query_df(
            """
            SELECT alert_type, severity, COUNT(*) AS alerts
            FROM fleet_alerts
            WHERE event_time > now() - interval '1 hour'
            GROUP BY alert_type, severity
            ORDER BY alerts DESC
            """
        )

        trend = query_df(
            """
            SELECT window_end,
                   SUM(distance_miles) AS miles,
                   SUM(fuel_gallons) AS gallons,
                   CASE WHEN SUM(fuel_gallons) > 0
                        THEN SUM(distance_miles) / SUM(fuel_gallons) END AS mpg
            FROM fleet_metrics
            WHERE window_end > now() - interval '45 minutes'
            GROUP BY window_end
            ORDER BY window_end
            """
        )

        state = query_df(
            """
            SELECT vehicle_id,
                   ROUND(cumulative_idle_seconds::numeric, 1) AS idle_seconds,
                   ROUND((cumulative_idle_seconds / 60.0)::numeric, 2) AS idle_minutes,
                   ROUND(cumulative_distance_miles::numeric, 2) AS distance_miles,
                   last_window_end, updated_at
            FROM fleet_vehicle_state
            ORDER BY cumulative_idle_seconds DESC
            """
        )

        totals = query_df(
            """
            SELECT
                (SELECT COUNT(*) FROM fleet_metrics) AS metric_windows,
                (SELECT COUNT(*) FROM fleet_alerts) AS alert_rows,
                (SELECT COUNT(DISTINCT vehicle_id) FROM fleet_vehicle_state) AS tracked_vehicles,
                (SELECT MAX(window_end) FROM fleet_metrics) AS latest_window
            """
        ).iloc[0]
    except Exception as exc:  # noqa: BLE001 - show a useful message in the UI
        st.error(
            "Cannot read from PostgreSQL yet. Is the stack healthy? "
            f"\n\n`{exc}`"
        )
        st.stop()

    st.title("🚚 Fleet Fuel Efficiency Monitor")
    st.markdown(
        '<div class="fleet-subtitle">Simulator → Kafka → NiFi → Spark Structured Streaming → PostgreSQL</div>',
        unsafe_allow_html=True,
    )
    st.markdown(
        '<span class="pipeline-chip">● LIVE</span>'
        '<span class="pipeline-chip">1-minute windows</span>'
        '<span class="pipeline-chip">auto-refresh 5s</span>',
        unsafe_allow_html=True,
    )
    st.write("")

    mpg_value = "—" if pd.isna(kpis["mpg"]) else f"{kpis['mpg']:.2f}"
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Active vehicles", f"{int(kpis['vehicles'])}")
    c2.metric("Fleet MPG (15 min)", mpg_value)
    c3.metric("Distance (15 min)", f"{kpis['miles']:,.2f} mi")
    c4.metric("Fuel (15 min)", f"{kpis['gallons']:,.2f} gal")
    c5.metric("Alerts (1 h)", f"{int(recent_alerts['alerts'].sum()) if not recent_alerts.empty else 0}")

    st.write("")
    fleet_tab, alerts_tab, health_tab = st.tabs(
        ["📊 Live fleet", "🚨 Alerts", "🩺 Pipeline health"]
    )

    with fleet_tab:
        left, right = st.columns([1.15, 1])

        with left:
            st.subheader("Latest window per vehicle")
            if latest.empty:
                st.info("Waiting for the first completed window — this takes about 90 seconds.")
            else:
                display = latest.copy()
                display["mpg"] = display["mpg"].round(2)
                display["avg_speed_mph"] = display["avg_speed_mph"].round(1)
                display["max_speed_mph"] = display["max_speed_mph"].round(1)
                display["distance_miles"] = display["distance_miles"].round(3)
                display["fuel_gallons"] = display["fuel_gallons"].round(3)
                display["idle_seconds"] = display["idle_seconds"].round(0)
                display["window_end"] = pd.to_datetime(display["window_end"]).dt.strftime(
                    "%H:%M:%S"
                )
                st.dataframe(
                    display[
                        [
                            "vehicle_id",
                            "window_end",
                            "mpg",
                            "avg_speed_mph",
                            "max_speed_mph",
                            "distance_miles",
                            "fuel_gallons",
                            "idle_seconds",
                            "speeding_events",
                            "harsh_brake_events",
                        ]
                    ],
                    use_container_width=True,
                    hide_index=True,
                    column_config={
                        "vehicle_id": "Vehicle",
                        "window_end": "Window end (UTC)",
                        "mpg": st.column_config.NumberColumn("MPG", format="%.2f"),
                        "avg_speed_mph": st.column_config.NumberColumn(
                            "Avg mph", format="%.1f"
                        ),
                        "max_speed_mph": st.column_config.NumberColumn(
                            "Max mph", format="%.1f"
                        ),
                        "distance_miles": st.column_config.NumberColumn(
                            "Miles", format="%.3f"
                        ),
                        "fuel_gallons": st.column_config.NumberColumn(
                            "Gallons", format="%.3f"
                        ),
                        "idle_seconds": st.column_config.NumberColumn(
                            "Idle (s)", format="%.0f"
                        ),
                        "speeding_events": st.column_config.NumberColumn(
                            "Speeding pings", format="%d"
                        ),
                        "harsh_brake_events": st.column_config.NumberColumn(
                            "Harsh brakes", format="%d"
                        ),
                    },
                )

        with right:
            st.subheader("MPG by vehicle")
            chart_data = latest.dropna(subset=["mpg"]).set_index("vehicle_id")["mpg"]
            if chart_data.empty:
                st.info("No MPG values yet.")
            else:
                st.bar_chart(chart_data, height=280, color="#22c55e")

            st.subheader("Fleet MPG trend")
            if trend.empty:
                st.info("Waiting for windows...")
            else:
                trend = trend.set_index("window_end")
                st.line_chart(trend["mpg"], height=220, color="#38bdf8")

    with alerts_tab:
        if alerts.empty:
            st.success("No alerts yet. The pipeline is clean.")
        else:
            counts = recent_alerts.pivot_table(
                index="alert_type", columns="severity", values="alerts", fill_value=0
            )
            st.subheader("Alerts in the last hour")
            st.bar_chart(counts, height=240)

            st.subheader("Recent alert history")
            display = alerts.copy()
            display["event_time"] = pd.to_datetime(display["event_time"]).dt.strftime(
                "%Y-%m-%d %H:%M:%S"
            )
            styled = display.style.map(
                lambda value: (
                    "background-color: #7f1d1d; color: #fecaca; font-weight: 600"
                    if value == "CRITICAL"
                    else "background-color: #78350f; color: #fde68a; font-weight: 600"
                    if value == "WARNING"
                    else ""
                ),
                subset=["severity"],
            )
            st.dataframe(
                styled,
                use_container_width=True,
                hide_index=True,
                column_config={
                    "event_time": "Event time (UTC)",
                    "speed_mph": st.column_config.NumberColumn(
                        "Speed mph", format="%.1f"
                    ),
                    "mpg": st.column_config.NumberColumn("MPG", format="%.2f"),
                    "idle_seconds": st.column_config.NumberColumn(
                        "Idle (s)", format="%.0f"
                    ),
                },
            )

    with health_tab:
        h1, h2, h3, h4 = st.columns(4)
        h1.metric("Metric windows", f"{int(totals['metric_windows']):,}")
        h2.metric("Alert rows", f"{int(totals['alert_rows']):,}")
        h3.metric("Tracked vehicles", f"{int(totals['tracked_vehicles'])}")
        latest_window = pd.to_datetime(totals["latest_window"]) if totals["latest_window"] else None
        h4.metric(
            "Latest window (UTC)",
            latest_window.strftime("%H:%M:%S") if latest_window is not None else "—",
        )

        st.subheader("Cumulative vehicle state")
        if state.empty:
            st.info("Waiting for Spark to write the first window.")
        else:
            st.dataframe(state, use_container_width=True, hide_index=True)

        with st.expander("How this dashboard reads the data"):
            st.markdown(
                """
                - `fleet_metrics` — one row per vehicle per 1-minute tumbling window.
                - `fleet_alerts` — deduplicated by `(vehicle_id, alert_type, event_time)`.
                - `fleet_vehicle_state` — cumulative idle seconds and distance per vehicle,
                  recomputed from `fleet_metrics` after every Spark micro-batch.
                - `fleet_latest_metrics` — view used for the live table above.

                Alerts fire when a window contains speed above the configured limit,
                a harsh-braking event, or at least the configured idle threshold.
                """
            )


render()
