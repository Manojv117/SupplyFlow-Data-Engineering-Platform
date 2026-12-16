
import streamlit as st
import pandas as pd
import sys
from pathlib import Path
import plotly.graph_objects as go

PROJECT_ROOT = Path(__file__).resolve().parent.parent

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.clickhouse_client import get_clickhouse_client


# =========================================================
# CONFIGURATION
# =========================================================

FRESHNESS_THRESHOLD_MINUTES = 1440

LAYERS = {
    "Bronze": "bronze",
    "Silver": "silver",
    "Gold": "gold",
}

EXPECTED_TABLES = {
    "Bronze": 11,
    "Silver": 11,
    "Gold": 3,
}


# =========================================================
# PAGE CONFIGURATION
# =========================================================

st.set_page_config(
    page_title="SupplyFlow Monitor",
    page_icon="📊",
    layout="wide"
)

st.title("SupplyFlow | Platform Health Monitor")
st.caption(
    "Medallion Data Pipeline | Quality | Observability | Execution Tracking"
)


# =========================================================
# DATABASE CONNECTION
# =========================================================

@st.cache_resource
def get_client():
    return get_clickhouse_client()


try:
    client = get_client()
    st.success("Connected to ClickHouse")
except Exception as exc:
    st.error(f"ClickHouse connection failed: {exc}")
    st.stop()


# =========================================================
# HELPER FUNCTIONS
# =========================================================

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


def get_execution_history():
    if not table_exists(
        "metadata.pipeline_execution_history"
    ):
        return pd.DataFrame()

    query = """
        SELECT
            layer,
            table_name,
            argMax(status, event_time) AS latest_status,
            argMax(rows_processed, event_time)
                AS rows_processed,
            argMax(duration_seconds, event_time)
                AS duration_seconds,
            argMax(error_message, event_time)
                AS error_message,
            max(event_time) AS last_event
        FROM metadata.pipeline_execution_history
        WHERE layer IN ('bronze', 'silver', 'gold')
        GROUP BY layer, table_name
        ORDER BY layer, table_name
    """

    return client.query_df(query)


def get_recent_execution_events():
    if not table_exists(
        "metadata.pipeline_execution_history"
    ):
        return pd.DataFrame()

    query = """
        SELECT
            event_time,
            run_id,
            pipeline,
            layer,
            table_name,
            status,
            rows_processed,
            duration_seconds,
            error_message
        FROM metadata.pipeline_execution_history
        WHERE layer IN ('bronze', 'silver', 'gold')
        ORDER BY event_time DESC
        LIMIT 100
    """

    return client.query_df(query)


# =========================================================
# SIDEBAR
# =========================================================

st.sidebar.header("Monitor Controls")

if st.sidebar.button("Refresh Dashboard"):
    st.cache_resource.clear()
    st.rerun()

st.sidebar.markdown("---")
st.sidebar.write("**Platform:** SupplyFlow")
st.sidebar.write("**Storage:** S3-compatible object storage")
st.sidebar.write("**Processing:** ClickHouse")
st.sidebar.write("**Architecture:** Medallion")
st.sidebar.write("**Tracked Tables:** 25")


# =========================================================
# LOAD DATA
# =========================================================

try:
    layer_data = {}

    for display_name, database in LAYERS.items():
        layer_data[display_name] = get_layer_metrics(database)

    execution_df = get_execution_history()
    recent_events_df = get_recent_execution_events()

except Exception as exc:
    st.error(f"Unable to load monitoring data: {exc}")
    st.stop()


# =========================================================
# 1. MEDALLION LAYER OVERVIEW
# =========================================================

st.header("1. Medallion Layer Overview")

columns = st.columns(3)

for column, (layer, dataframe) in zip(
    columns, layer_data.items()
):
    with column:

        total_tables = len(dataframe)

        total_rows = (
            int(dataframe["row_count"].sum())
            if not dataframe.empty
            else 0
        )

        st.metric(
            f"{layer} Tables",
            f"{total_tables}/{EXPECTED_TABLES[layer]}"
        )

        st.metric(
            f"{layer} Rows",
            f"{total_rows:,}"
        )


# =========================================================
# 2. TABLE-LEVEL MONITORING
# =========================================================

st.header("2. Table-Level Monitoring")

for layer, dataframe in layer_data.items():

    with st.expander(
        f"{layer} Layer",
        expanded=True
    ):

        if dataframe.empty:
            st.info("No active table parts found.")

        else:
            st.dataframe(
                dataframe,
                use_container_width=True,
                hide_index=True
            )


# =========================================================
# 3. PIPELINE EXECUTION MONITORING
# =========================================================

st.header("3. Pipeline Execution Monitoring")

if execution_df.empty:

    st.warning(
        "No pipeline execution records found. "
        "Run the Bronze, Silver, and Gold pipelines."
    )

else:

    execution_df["layer_display"] = (
        execution_df["layer"].str.capitalize()
    )

    total_tracked = len(execution_df)

    success_count = int(
        (execution_df["latest_status"] == "SUCCESS").sum()
    )

    failed_count = int(
        (execution_df["latest_status"] == "FAILED").sum()
    )

    running_count = int(
        (execution_df["latest_status"] == "RUNNING").sum()
    )

    c1, c2, c3, c4 = st.columns(4)

    c1.metric("Tracked Tables", total_tracked)
    c2.metric("Successful", success_count)
    c3.metric("Failed", failed_count)
    c4.metric("Running", running_count)

    st.subheader("Execution Status by Layer")

    layer_status = (
        execution_df.groupby(
            ["layer_display", "latest_status"]
        )
        .size()
        .reset_index(name="table_count")
    )

    st.dataframe(
        layer_status,
        use_container_width=True,
        hide_index=True
    )

    st.subheader("Latest Table Execution Status")

    display_execution = execution_df[
        [
            "layer_display",
            "table_name",
            "latest_status",
            "rows_processed",
            "duration_seconds",
            "last_event"
        ]
    ].copy()

    display_execution.columns = [
        "Layer",
        "Table",
        "Latest Status",
        "Rows Processed",
        "Duration (seconds)",
        "Last Event"
    ]

    st.dataframe(
        display_execution,
        use_container_width=True,
        hide_index=True
    )

    failed_df = execution_df[
        execution_df["latest_status"] == "FAILED"
    ]

    if not failed_df.empty:

        st.subheader("Pipeline Failures")

        st.dataframe(
            failed_df[
                [
                    "layer_display",
                    "table_name",
                    "error_message",
                    "last_event"
                ]
            ],
            use_container_width=True,
            hide_index=True
        )


# =========================================================
# 4. EXECUTION EVENT HISTORY
# =========================================================

st.header("4. Pipeline Execution History")

if recent_events_df.empty:

    st.info("No execution events available.")

else:

    st.caption(
        "Append-only execution event history. "
        "Each table normally has RUNNING and terminal events."
    )

    selected_layer = st.selectbox(
        "Filter by layer",
        ["All", "bronze", "silver", "gold"]
    )

    filtered_events = recent_events_df.copy()

    if selected_layer != "All":
        filtered_events = filtered_events[
            filtered_events["layer"] == selected_layer
        ]

    st.dataframe(
        filtered_events,
        use_container_width=True,
        hide_index=True
    )


# =========================================================
# 5. DATA FRESHNESS MONITORING
# =========================================================

st.header("5. Data Freshness")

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

    c1.metric(
        "Fresh Tables",
        status_counts.get("Fresh", 0)
    )

    c2.metric(
        "Stale Tables",
        status_counts.get("Stale", 0)
    )

    c3.metric(
        "Unknown",
        status_counts.get("Unknown", 0)
    )


# =========================================================
# 6. DATA QUALITY MONITORING
# =========================================================

st.header("6. Data Quality Results")

quality_df = get_quality_summary()

if quality_df.empty:

    st.info("No quality results available.")

else:

    st.dataframe(
        quality_df,
        use_container_width=True,
        hide_index=True
    )

    total_checks = int(
        quality_df["total_checks"].sum()
    )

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


# =========================================================
# 7. INTERACTIVE PIPELINE ARCHITECTURE
# =========================================================

st.header("7. Interactive Pipeline Architecture")

st.caption(
    "Select a node to inspect its role and dependencies. "
    "Arrows show the high-level data and monitoring flow."
)

nodes = [
    {
        "name": "Object Storage",
        "x": 0,
        "y": 2,
        "role": "Storage",
        "description": (
            "S3-compatible object storage. "
            "Holds the source ORC files used by Bronze ingestion."
        )
    },
    {
        "name": "Bronze",
        "x": 1,
        "y": 2,
        "role": "Data Layer",
        "description": (
            "Raw ingestion layer containing 11 Northwind tables. "
            "Data is loaded from ORC objects into ClickHouse Bronze."
        )
    },
    {
        "name": "Silver",
        "x": 2,
        "y": 2,
        "role": "Data Layer",
        "description": (
            "Cleaned and transformed layer containing 11 tables. "
            "Includes standardization, type handling and relationship checks."
        )
    },
    {
        "name": "Sales Summary",
        "x": 3,
        "y": 3,
        "role": "Gold Analytics",
        "description": (
            "Daily sales metrics, order counts, quantities, "
            "gross revenue and net revenue."
        )
    },
    {
        "name": "Product Performance",
        "x": 3,
        "y": 2,
        "role": "Gold Analytics",
        "description": (
            "Product and category performance, quantities sold, "
            "orders and revenue."
        )
    },
    {
        "name": "Customer Summary",
        "x": 3,
        "y": 1,
        "role": "Gold Analytics",
        "description": (
            "Customer-level order counts, purchased quantities, "
            "total spend and first/last order dates."
        )
    },
    {
        "name": "Quality Framework",
        "x": 1,
        "y": 0,
        "role": "Data Quality",
        "description": (
            "Configuration-driven quality checks, primary-key "
            "validation and synthetic tenant isolation checks."
        )
    },
    {
        "name": "Execution Tracker",
        "x": 2,
        "y": 0,
        "role": "Observability",
        "description": (
            "Records RUNNING, SUCCESS and FAILED events, "
            "row counts, durations and error messages in "
            "metadata.pipeline_execution_history."
        )
    },
    {
        "name": "Health Monitor",
        "x": 3,
        "y": 0,
        "role": "Dashboard",
        "description": (
            "Streamlit dashboard for layer metrics, data freshness, "
            "quality results, execution history and pipeline status."
        )
    }
]

edges = [
    ("Object Storage", "Bronze"),
    ("Bronze", "Silver"),
    ("Silver", "Sales Summary"),
    ("Silver", "Product Performance"),
    ("Silver", "Customer Summary"),
    ("Bronze", "Quality Framework"),
    ("Silver", "Quality Framework"),
    ("Sales Summary", "Quality Framework"),
    ("Product Performance", "Quality Framework"),
    ("Customer Summary", "Quality Framework"),
    ("Bronze", "Execution Tracker"),
    ("Silver", "Execution Tracker"),
    ("Sales Summary", "Execution Tracker"),
    ("Product Performance", "Execution Tracker"),
    ("Customer Summary", "Execution Tracker"),
    ("Quality Framework", "Health Monitor"),
    ("Execution Tracker", "Health Monitor")
]

node_lookup = {
    node["name"]: node
    for node in nodes
}

fig = go.Figure()

# Draw connections.
for source, target in edges:

    source_node = node_lookup[source]
    target_node = node_lookup[target]

    fig.add_trace(
        go.Scatter(
            x=[source_node["x"], target_node["x"]],
            y=[source_node["y"], target_node["y"]],
            mode="lines",
            line=dict(
                width=1.5,
                color="#8293A6"
            ),
            hoverinfo="skip",
            showlegend=False
        )
    )


# Draw selectable architecture nodes.
fig.add_trace(
    go.Scatter(
        x=[node["x"] for node in nodes],
        y=[node["y"] for node in nodes],
        mode="markers+text",
        text=[node["name"] for node in nodes],
        textposition="top center",
        customdata=[
            [node["name"], node["role"], node["description"]]
            for node in nodes
        ],
        marker=dict(
            size=32,
            color=[
                "#D99A36" if node["role"] == "Data Layer"
                else "#319B83" if node["role"] == "Gold Analytics"
                else "#547DB5" if node["role"] == "Storage"
                else "#8B6BB1"
                for node in nodes
            ],
            line=dict(
                color="white",
                width=1
            )
        ),
        hovertemplate=(
            "<b>%{customdata[0]}</b><br>"
            "%{customdata[1]}<br>"
            "%{customdata[2]}"
            "<extra></extra>"
        ),
        showlegend=False
    )
)

fig.update_layout(
    height=600,
    showlegend=False,
    plot_bgcolor="rgba(0,0,0,0)",
    paper_bgcolor="rgba(0,0,0,0)",
    xaxis=dict(
        visible=False,
        range=[-0.5, 3.7]
    ),
    yaxis=dict(
        visible=False,
        range=[-0.5, 3.7]
    ),
    margin=dict(
        l=20,
        r=20,
        t=30,
        b=20
    ),
    clickmode="event+select"
)

graph_event = st.plotly_chart(
    fig,
    use_container_width=True,
    on_select="rerun",
    selection_mode="points",
    key="supplyflow_architecture"
)

# Show details for the selected node.
selected_points = (
    graph_event.selection.points
    if graph_event and graph_event.selection
    else []
)

if selected_points:

    selected_index = selected_points[0]["point_index"]

    selected_node = nodes[selected_index]

    st.subheader(
        f"Component: {selected_node['name']}"
    )

    st.write(
        f"**Category:** {selected_node['role']}"
    )

    st.write(
        selected_node["description"]
    )

    incoming = [
        source
        for source, target in edges
        if target == selected_node["name"]
    ]

    outgoing = [
        target
        for source, target in edges
        if source == selected_node["name"]
    ]

    st.write(
        "**Upstream dependencies:** "
        + (", ".join(incoming) if incoming else "None")
    )

    st.write(
        "**Downstream dependencies:** "
        + (", ".join(outgoing) if outgoing else "None")
    )

else:

    st.info(
        "Select any architecture node to view component details."
    )


# =========================================================
# FOOTER
# =========================================================

st.divider()

st.caption(
    "SupplyFlow Monitoring | ClickHouse-powered "
    "Data Engineering Platform"
)
