"""Single-page batch + live dashboard for the NYC Yellow Taxi assessment."""
from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text

from taxi_pipeline.config import DATABASE_URL

st.set_page_config(page_title="NYC Taxi | Engineering Command Center", page_icon="🚕",
                   layout="wide", initial_sidebar_state="expanded")

st.markdown("""
<style>
  .block-container { padding-top: 1.35rem; max-width: 1480px; }
  .main-title { font-weight: 750; letter-spacing: -.045em; font-size: 2.5rem; margin: 0; }
  .subhead { font-size: .92rem; opacity: .72; margin-bottom: 1.35rem; }
  [data-testid="stMetric"] {background: rgba(83,118,170,.08); padding: 13px 17px;
                            border-radius: 10px; border: 1px solid rgba(128,128,128,.18);}
  .tiny-note {font-size: .77rem; opacity:.73;}
</style>
""", unsafe_allow_html=True)


@st.cache_resource
def engine():
    return create_engine(DATABASE_URL, pool_pre_ping=True, pool_size=3)


@st.cache_data(ttl=20, show_spinner=False)
def query(sql: str, month: str | None = None) -> pd.DataFrame:
    params = {"month": month} if month is not None else {}
    with engine().connect() as connection:
        return pd.read_sql(text(sql), connection, params=params)


st.markdown('<p class="main-title">🚕 NYC Taxi / Engineering Command Center</p>',
            unsafe_allow_html=True)
st.markdown('<p class="subhead">Batch warehouse performance · Dimensional KPIs · Data quality · Live Kafka analytics</p>',
            unsafe_allow_html=True)

try:
    loaded_months = query("SELECT DISTINCT trim(source_month) AS month FROM mart.fact_taxi_trips ORDER BY 1")
except Exception as exc:
    st.error("PostgreSQL is unavailable. Start `docker compose up -d db` and run the batch flow.")
    st.code(str(exc))
    st.stop()

month_options = ["All"] + loaded_months["month"].tolist()
with st.sidebar:
    st.header("Overview filters")
    month = st.selectbox("Pickup source month", month_options, index=0)
    st.caption("TLC records contain New York local pickup times; event-time streaming uses UTC.")
    if st.button("Refresh data", use_container_width=True):
        query.clear()
        st.rerun()
    st.divider()
    st.markdown("**Data source**")
    st.caption("NYC TLC Yellow Taxi Parquet · January / February 2023")
    st.markdown("**Processing**")
    st.caption("Prefect 3 + PostgreSQL 16 · Kafka 3 brokers + Prometheus")

selected = None if month == "All" else month
where = "WHERE (:month IS NULL OR source_month = :month)"

kpis = query(f"""
SELECT COUNT(*) AS rides,
       COALESCE(SUM(total_amount),0) AS revenue,
       COALESCE(SUM(fare_amount) / NULLIF(SUM(trip_distance_miles),0),0) AS fare_per_mile,
       COALESCE(AVG(duration_minutes),0) AS average_duration
FROM mart.fact_taxi_trips {where}
""", selected).iloc[0]

if not kpis["rides"]:
    st.info("No trips loaded yet. Run `python -m taxi_pipeline.cli batch` to populate the dashboard.")
    st.stop()

a, b, c, d = st.columns(4)
a.metric("Valid taxi trips", f"{int(kpis['rides']):,}")
b.metric("Reported revenue", f"${float(kpis['revenue']):,.0f}")
c.metric("Weighted fare / mile", f"${float(kpis['fare_per_mile']):,.2f}")
d.metric("Avg trip duration", f"{float(kpis['average_duration']):,.1f} min")

hour = query(f"""
SELECT f.pickup_hour_key AS hour, COUNT(*) AS trips
FROM mart.fact_taxi_trips f {where}
GROUP BY f.pickup_hour_key ORDER BY f.pickup_hour_key
""", selected)
payment = query(f"""
SELECT p.payment_name AS payment_type, COUNT(*) AS trips,
       SUM(f.total_amount) AS revenue
FROM mart.fact_taxi_trips f
JOIN mart.dim_payment p ON p.payment_type=f.payment_type
{where}
GROUP BY p.payment_name ORDER BY revenue DESC
""", selected)

left, right = st.columns(2, gap="large")
with left:
    st.subheader("Peak ride hours")
    fig = px.bar(hour, x="hour", y="trips", color="trips", color_continuous_scale="Blues",
                 labels={"hour": "Pickup hour (NY local)", "trips": "Trips"})
    fig.update_layout(showlegend=False, coloraxis_showscale=False, margin=dict(l=8,r=8,t=6,b=0))
    fig.update_xaxes(dtick=2)
    st.plotly_chart(fig, use_container_width=True)
with right:
    st.subheader("Total revenue by payment type")
    fig = px.bar(payment, x="payment_type", y="revenue", color="revenue",
                 color_continuous_scale="Teal", labels={"payment_type":"Payment type", "revenue":"USD"})
    fig.update_layout(showlegend=False, coloraxis_showscale=False, margin=dict(l=8,r=8,t=6,b=0))
    st.plotly_chart(fig, use_container_width=True)

trend = query(f"""
SELECT d.calendar_date AS date, COUNT(*) AS trips,
       SUM(f.total_amount) AS reported_revenue
FROM mart.fact_taxi_trips f
JOIN mart.dim_date d ON d.date_key=f.pickup_date_key
{where}
GROUP BY d.calendar_date ORDER BY d.calendar_date
""", selected)
st.subheader("Daily ride volume")
fig = px.area(trend, x="date", y="trips", labels={"date":"Pickup date", "trips":"Trips"})
fig.update_layout(margin=dict(l=8,r=8,t=5,b=0))
st.plotly_chart(fig, use_container_width=True)

st.caption("Method: fare/mile = SUM(fare_amount) / SUM(trip_distance). Revenue uses TLC total_amount, which excludes unrecorded cash tips; charge refunds/outliers are excluded under the documented data-quality policy.")

st.divider()
st.subheader("ETL reliability and data quality")
audit = query("""
SELECT source_month AS month, status, extracted_rows, valid_rows, rejected_rows,
       inserted_rows, started_at, finished_at
FROM etl.pipeline_runs ORDER BY run_id DESC LIMIT 12
""")
if not audit.empty:
    st.dataframe(audit, hide_index=True, use_container_width=True)
    dq = query("""
    SELECT reason, SUM(rejected_count) AS rejected_rows
    FROM etl.rejection_summary GROUP BY reason ORDER BY rejected_rows DESC
    """)
    if not dq.empty:
        l, r = st.columns([1,2])
        with l:
            st.metric("Records rejected by QA (all runs)", f"{int(dq['rejected_rows'].sum()):,}")
            st.caption("Audit totals count all executions; reruns count again in audit, not in the fact table.")
        with r:
            st.dataframe(dq, hide_index=True, use_container_width=True)

st.divider()
st.subheader("Real-time 5-minute sliding windows")
st.caption("Window length 5 minutes, slide 1 minute, 120-second allowed lateness; original 2023 trip dates are retained separately.")
stream = query("""
SELECT window_start, SUM(trip_count) AS trips, SUM(total_revenue) AS revenue
FROM stream.taxi_window_agg
WHERE window_start >= NOW() - INTERVAL '30 minutes'
GROUP BY window_start ORDER BY window_start
""")
if stream.empty:
    st.info("Start Kafka, then the producer and consumer to activate live window analytics.")
else:
    fig = px.line(stream, x="window_start", y="trips", markers=True,
                  labels={"window_start":"Window start (UTC)", "trips":"Events in 5-minute window"})
    fig.update_layout(margin=dict(l=8,r=8,t=5,b=0))
    st.plotly_chart(fig, use_container_width=True)
    st.caption("Overlapping windows count an event in up to five windows; do not sum across windows as if unique rides.")
