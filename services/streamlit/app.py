import os

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "mlwarehouse")
POSTGRES_USER = os.getenv("POSTGRES_USER", "mluser")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "mlpassword")

WEEKDAY_NAMES = {1: "Sun", 2: "Mon", 3: "Tue", 4: "Wed", 5: "Thu", 6: "Fri", 7: "Sat"}
WEEKDAY_ORDER = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]


def get_engine():
    url = (
        f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
        f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
    )
    return create_engine(url)


@st.cache_data(ttl=300)
def load_rides() -> pd.DataFrame:
    with get_engine().connect() as conn:
        return pd.read_sql(text("SELECT ride_date, ride_hour, weekday, ride_count FROM aggregated_rides"), conn)


@st.cache_data(ttl=300)
def load_ingestion_runs() -> pd.DataFrame:
    with get_engine().connect() as conn:
        return pd.read_sql(
            text(
                "SELECT source_file_name, row_count, status, started_at, finished_at "
                "FROM ingestion_runs ORDER BY started_at DESC LIMIT 20"
            ),
            conn,
        )


st.set_page_config(page_title="Bike Sharing Analytics", page_icon="🚲", layout="wide")

st.title("🚲 Bike Sharing Analytics")
st.caption("Aggregated ride data from the feature store — refreshes every 5 minutes.")

if st.button("Refresh now"):
    st.cache_data.clear()

try:
    df = load_rides()
except Exception as e:
    st.error(f"Could not connect to the database: {e}")
    st.stop()

if df.empty:
    st.warning("No aggregated data yet. The Spark DAG has not run successfully.")
    st.stop()

df["ride_date"] = pd.to_datetime(df["ride_date"])
df["weekday_name"] = df["weekday"].map(WEEKDAY_NAMES)

# ── KPI row ──────────────────────────────────────────────────────────────────
total_rides = int(df["ride_count"].sum())
date_min = df["ride_date"].min().strftime("%Y-%m-%d")
date_max = df["ride_date"].max().strftime("%Y-%m-%d")
unique_days = df["ride_date"].nunique()

col1, col2, col3 = st.columns(3)
col1.metric("Total Rides", f"{total_rides:,}")
col2.metric("Date Range", f"{date_min} → {date_max}")
col3.metric("Days Covered", unique_days)

st.divider()

# ── Daily rides over time ─────────────────────────────────────────────────────
daily = df.groupby("ride_date", as_index=False)["ride_count"].sum()

fig_daily = px.line(
    daily,
    x="ride_date",
    y="ride_count",
    labels={"ride_date": "Date", "ride_count": "Rides"},
    title="Daily Rides Over Time",
)
fig_daily.update_traces(line_color="#1f77b4")
fig_daily.update_layout(hovermode="x unified")
st.plotly_chart(fig_daily, use_container_width=True)

# ── Hour + Weekday side by side ───────────────────────────────────────────────
col_left, col_right = st.columns(2)

hourly = df.groupby("ride_hour", as_index=False)["ride_count"].sum().sort_values("ride_hour")
fig_hour = px.bar(
    hourly,
    x="ride_hour",
    y="ride_count",
    labels={"ride_hour": "Hour of Day", "ride_count": "Rides"},
    title="Rides by Hour of Day",
)
fig_hour.update_traces(marker_color="#ff7f0e")
fig_hour.update_layout(xaxis=dict(tickmode="linear", dtick=1))
col_left.plotly_chart(fig_hour, use_container_width=True)

weekly = (
    df.groupby("weekday_name", as_index=False)["ride_count"]
    .sum()
    .assign(weekday_name=lambda d: pd.Categorical(d["weekday_name"], categories=WEEKDAY_ORDER, ordered=True))
    .sort_values("weekday_name")
)
fig_week = px.bar(
    weekly,
    x="weekday_name",
    y="ride_count",
    labels={"weekday_name": "Day of Week", "ride_count": "Rides"},
    title="Rides by Day of Week",
)
fig_week.update_traces(marker_color="#2ca02c")
col_right.plotly_chart(fig_week, use_container_width=True)

# ── Ingestion history ─────────────────────────────────────────────────────────
st.divider()
st.subheader("Ingestion History")

try:
    runs = load_ingestion_runs()
    if runs.empty:
        st.info("No ingestion runs recorded yet.")
    else:
        runs["started_at"] = pd.to_datetime(runs["started_at"]).dt.strftime("%Y-%m-%d %H:%M")
        runs["finished_at"] = pd.to_datetime(runs["finished_at"]).dt.strftime("%Y-%m-%d %H:%M")
        runs["row_count"] = runs["row_count"].apply(lambda x: f"{x:,}")
        st.dataframe(
            runs.rename(columns={
                "source_file_name": "File",
                "row_count": "Rows",
                "status": "Status",
                "started_at": "Started",
                "finished_at": "Finished",
            }),
            use_container_width=True,
            hide_index=True,
        )
except Exception as e:
    st.warning(f"Could not load ingestion history: {e}")
