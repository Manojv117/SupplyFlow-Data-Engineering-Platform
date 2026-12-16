
from datetime import datetime, timezone
import time
import uuid

from ingestion.clickhouse_client import get_clickhouse_client


def initialize_execution_table(client):
    client.command("""
        CREATE DATABASE IF NOT EXISTS metadata
    """)

    client.command("""
        CREATE TABLE IF NOT EXISTS metadata.pipeline_execution_history
        (
            event_time DateTime64(3, 'UTC'),
            run_id String,
            pipeline String,
            layer String,
            table_name String,
            status String,
            rows_processed Nullable(UInt64),
            duration_seconds Nullable(Float64),
            error_message String
        )
        ENGINE = MergeTree
        ORDER BY (run_id, event_time, layer, table_name)
    """)


def record_event(
    client,
    run_id,
    pipeline,
    layer,
    table_name,
    status,
    rows_processed=None,
    duration_seconds=None,
    error_message=""
):
    client.insert(
        "metadata.pipeline_execution_history",
        [[
            datetime.now(timezone.utc),
            run_id,
            pipeline,
            layer,
            table_name,
            status,
            rows_processed,
            duration_seconds,
            error_message[:2000]
        ]],
        column_names=[
            "event_time",
            "run_id",
            "pipeline",
            "layer",
            "table_name",
            "status",
            "rows_processed",
            "duration_seconds",
            "error_message"
        ]
    )


def start_execution(pipeline, layer, table_name):
    client = get_clickhouse_client()
    initialize_execution_table(client)

    run_id = str(uuid.uuid4())
    start_time = time.perf_counter()

    record_event(
        client=client,
        run_id=run_id,
        pipeline=pipeline,
        layer=layer,
        table_name=table_name,
        status="RUNNING"
    )

    print(
        f"TRACKING STARTED: {pipeline} | "
        f"{layer}.{table_name} | {run_id}"
    )

    return {
        "run_id": run_id,
        "pipeline": pipeline,
        "layer": layer,
        "table_name": table_name,
        "start_time": start_time
    }


def finish_execution(
    execution,
    status,
    rows_processed=None,
    error_message=""
):
    client = get_clickhouse_client()

    duration = round(
        time.perf_counter() - execution["start_time"],
        3
    )

    record_event(
        client=client,
        run_id=execution["run_id"],
        pipeline=execution["pipeline"],
        layer=execution["layer"],
        table_name=execution["table_name"],
        status=status,
        rows_processed=rows_processed,
        duration_seconds=duration,
        error_message=error_message
    )

    print(
        f"TRACKING {status}: "
        f"{execution['layer']}.{execution['table_name']} | "
        f"Duration: {duration}s"
    )
