
import streamlit as st
import pandas as pd
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.clickhouse_client import get_clickhouse_client


# ---------------- CONFIGURATION ----------------

FRESHNESS_THRESHOLD_MINUTES = 1440

LAYERS = {
    "Bronze": "bronze",
    "Silver": "silver",
    "Gold": "gold",
}


# ---------------- PAGE CONFIGURATION ----------------

st.set_page_config(
    page_title="SupplyFlow Monitor",
    page_icon="📊",
    layout="wide"
)

st.title("SupplyFlow | Platform Health Monitor")
st.caption("Medallion Pipeline Monitoring Dashboard")


# ---------------- DATABASE CONNECTION ----------------

@st.cache_resource
def get_client():
    return get_clickhouse_client()


try:
    client = get_client()
    st.success("Connected to ClickHouse")
except Exception as exc:
    st.error(f"ClickHouse connection failed: {exc}")
    st.stop()


# ---------------- HELPER FUNCTIONS ----------------

def table_exists(table_name):
    result = client.query(
        f"EXISTS TABLE {table_name}"
    )
    return bool(result.result_rows[0][0])


def get_layer_metrics(database):
    query = f"""
        SELECT
            table,
            sum(rows) AS row_count,
            max(modification_time) AS last_modified
        FROM system.parts
        WHERE active = 1
          AND database = '{database}'
        GROUP BY table
        ORDER BY table
    """

    return client.query_df(query)


def get_latest_freshness():
    if not table_exists("metadata.table_freshness_history"):
        return pd.DataFrame()

    query = """
        SELECT
            layer,
            table_name,
            argMax(row_count, snapshot_at) AS row_count,
            argMax(last_modified_at, snapshot_at)
                AS last_modified_at,
            argMax(freshness_minutes, snapshot_at)
                AS freshness_minutes,
            max(snapshot_at) AS snapshot_at
        FROM metadata.table_freshness_history
        GROUP BY layer, table_name
        ORDER BY layer, table_name
    """

    return client.query_df(query)


def get_quality_summary():
    if not table_exists("metadata.quality_results"):
        return pd.DataFrame()

    latest_run = client.query("""
        SELECT run_id
        FROM metadata.quality_results
        ORDER BY checked_at DESC
        LIMIT 1
    """).result_rows

    if not latest_run:
        return pd.DataFrame()

    run_id = latest_run[0][0]

    query = """
        SELECT
            layer,
            status,
            count() AS total_checks,
            sum(failed_rows) AS failed_rows
        FROM metadata.quality_results
        WHERE run_id = %(run_id)s
        GROUP BY layer, status
        ORDER BY layer, status
    """

    return client.query_df(
        query,
        parameters={"run_id": run_id}
    )


# ---------------- SIDEBAR ----------------

st.sidebar.header("Monitor Controls")

if st.sidebar.button("Refresh Dashboard"):
    st.cache_resource.clear()
    st.rerun()

st.sidebar.markdown("---")
st.sidebar.write("**Platform:** SupplyFlow")
st.sidebar.write("**Storage:** S3-compatible object storage")
st.sidebar.write("**Processing:** ClickHouse")
st.sidebar.write("**Architecture:** Medallion")


# ---------------- LAYER METRICS ----------------

st.header("1. Medallion Layer Overview")

layer_data = {}

for display_name, database in LAYERS.items():
    try:
        layer_data[display_name] = get_layer_metrics(database)
    except Exception as exc:
        st.warning(f"Could not read {database}: {exc}")
        layer_data[display_name] = pd.DataFrame()

columns = st.columns(3)

for column, (layer, dataframe) in zip(
    columns, layer_data.items()
):
    with column:
        if not dataframe.empty:
            total_tables = len(dataframe)
            total_rows = int(dataframe["row_count"].sum())
        else:
            total_tables = 0
            total_rows = 0

        st.metric(f"{layer} Tables", total_tables)
        st.metric(f"{layer} Rows", f"{total_rows:,}")


# ---------------- TABLE DETAILS ----------------

st.header("2. Table-Level Monitoring")

for layer, dataframe in layer_data.items():
    with st.expander(f"{layer} Layer", expanded=True):
        if dataframe.empty:
            st.info("No active table parts found.")
        else:
            st.dataframe(
                dataframe,
                use_container_width=True,
                hide_index=True
            )


# ---------------- FRESHNESS MONITORING ----------------

st.header("3. Data Freshness")

freshness_df = get_latest_freshness()

if freshness_df.empty:
    st.warning(
        "No freshness snapshots found. "
        "Run: python -m observability.health_collector"
    )
else:
    freshness_df["health"] = freshness_df[
        "freshness_minutes"
    ].apply(
        lambda value:
            "Unknown" if pd.isna(value)
            else (
                "Stale"
                if value > FRESHNESS_THRESHOLD_MINUTES
                else "Fresh"
            )
    )

    st.dataframe(
        freshness_df,
        use_container_width=True,
        hide_index=True
    )

    status_counts = freshness_df["health"].value_counts()

    c1, c2, c3 = st.columns(3)

    c1.metric("Fresh Tables", status_counts.get("Fresh", 0))
    c2.metric("Stale Tables", status_counts.get("Stale", 0))
    c3.metric("Unknown", status_counts.get("Unknown", 0))


# ---------------- QUALITY MONITORING ----------------

st.header("4. Data Quality Results")

quality_df = get_quality_summary()

if quality_df.empty:
    st.info("No quality results available.")
else:
    st.dataframe(
        quality_df,
        use_container_width=True,
        hide_index=True
    )

    total_checks = int(quality_df["total_checks"].sum())

    passed_checks = int(
        quality_df.loc[
            quality_df["status"] == "PASS",
            "total_checks"
        ].sum()
    )

    failed_checks = int(
        quality_df.loc[
            quality_df["status"] == "FAIL",
            "total_checks"
        ].sum()
    )

    c1, c2, c3 = st.columns(3)

    c1.metric("Total Checks", total_checks)
    c2.metric("Passed", passed_checks)
    c3.metric("Failed", failed_checks)


# ---------------- PIPELINE LINEAGE ----------------

st.header("5. Pipeline Lineage")

st.markdown("""
```text
              BRONZE
                 |
                 v
               SILVER
                 |
        +--------+---------+
        |        |         |
        v        v         v
      SALES   PRODUCT   CUSTOMER
     SUMMARY PERFORMANCE SUMMARY
                 |
                 v
          GOLD ANALYTICS
```
""")

st.caption(
    "Lineage overview: source dependencies are defined "
    "in observability/lineage.yaml."
)

# ---------------- FOOTER ----------------

st.divider()

st.caption(
    "SupplyFlow Monitoring | ClickHouse-powered "
    "Data Engineering Platform"
)
