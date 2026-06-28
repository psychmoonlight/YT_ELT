# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # utils/logger.py
# MAGIC **Purpose:** Single event logger for the YT_ELT pipeline.
# MAGIC - Replaces both `pipeline_audit` and `pipeline_errors`
# MAGIC - One row per event (STARTED, COMPLETED, ERROR, FAILED, SKIPPED)
# MAGIC - Keyed by `run_id` derived from source_file timestamp
# MAGIC - Import via: `%run ../utils/logger`

# COMMAND ----------

from pyspark.sql import SparkSession
from datetime import datetime, timezone

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

# ── Step 1: Create pipeline_events table if not exists ─────────────────────────
spark.sql("""
    CREATE TABLE IF NOT EXISTS yt_silver.pipeline_events (
        run_id          STRING,       -- source_file timestamp e.g. 2026-06-20_06-00-00
        task_name       STRING,       -- setup / extract / load_bronze_channels etc
        event_type      STRING,       -- STARTED / COMPLETED / ERROR / FAILED / SKIPPED
        message         STRING,       -- human readable detail
        rows_affected   INTEGER,      -- optional: rows ingested/merged/deleted
        created_at      TIMESTAMP     -- when this event was logged
    )
    USING DELTA
    TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
    COMMENT 'Single event log — audit + errors combined, one row per pipeline event'
""")

# COMMAND ----------

# ── Step 2: Core logging function ──────────────────────────────────────────────
def log_event(
    run_id       : str,
    task_name    : str,
    event_type   : str,
    message      : str,
    rows_affected: int = None
):
    """
    Write one event row to yt_silver.pipeline_events.

    Parameters:
        run_id        : source_file timestamp e.g. '2026-06-20_06-00-00'
        task_name     : name of the notebook/task e.g. 'load_bronze_channels'
        event_type    : STARTED | COMPLETED | ERROR | FAILED | SKIPPED
        message       : human readable detail
        rows_affected : optional count of rows affected (ingested/merged/deleted)

    Usage:
        log_event(run_id, "load_bronze_channels", "STARTED",   "Reading channels JSON")
        log_event(run_id, "load_bronze_channels", "COMPLETED", "1 row ingested", rows_affected=1)
        log_event(run_id, "load_bronze_channels", "ERROR",     str(e))
    """
    try:
        event_row = [{
            "run_id"        : run_id,
            "task_name"     : task_name,
            "event_type"    : event_type,
            "message"       : str(message)[:1000],  # cap at 1000 chars
            "rows_affected" : rows_affected,
            "created_at"    : str(datetime.now(timezone.utc))
        }]

        spark.createDataFrame(event_row) \
             .write \
             .format("delta") \
             .mode("append") \
             .saveAsTable("yt_silver.pipeline_events")

        # Always print to notebook logs too (visible in Workflows UI task output)
        symbol = {
            "STARTED"   : "▶",
            "COMPLETED" : "✅",
            "ERROR"     : "❌",
            "FAILED"    : "💀",
            "SKIPPED"   : "⏭"
        }.get(event_type, "•")

        rows_str = f" | rows: {rows_affected}" if rows_affected is not None else ""
        print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] "
              f"{symbol} {task_name.upper()} — {event_type}{rows_str} — {message}")

    except Exception as log_err:
        # Logger must NEVER crash the pipeline
        # If Delta write fails, at least print to notebook output
        print(f"[LOGGER ERROR] Could not write to pipeline_events: {log_err}")
        print(f"[ORIGINAL EVENT] {run_id} | {task_name} | {event_type} | {message}")


# COMMAND ----------

# ── Step 3: Helper — log error AND raise exception ─────────────────────────────
def log_and_raise(
    run_id    : str,
    task_name : str,
    error     : Exception,
    message   : str = None
):
    """
    Log an ERROR event to pipeline_events AND re-raise the exception.
    Use this in except blocks when you want:
      1. Permanent record in Delta       ← log_event writes it
      2. Task marked RED in Workflows UI ← raise re-triggers it

    Usage:
        try:
            # your code
        except Exception as e:
            log_and_raise(run_id, "load_bronze_videos", e)
    """
    error_message = message or str(error)
    log_event(run_id, task_name, "ERROR", error_message)
    raise error


# COMMAND ----------

# ── Step 4: Helper — derive run_id from source_file ───────────────────────────
def get_run_id(source_file: str) -> str:
    """
    Extract run_id from source_file name.
    source_file : '@handle_channels_2026-06-20_19-41-48.json'
    run_id      : '2026-06-20_19-41-48'

    Falls back to current timestamp if parsing fails.
    """
    try:
        # Extract timestamp portion from filename
        # Pattern: anything_YYYY-MM-DD_HH-MM-SS.json
        parts  = source_file.replace(".json", "").split("_")
        run_id = f"{parts[-3]}_{parts[-2]}_{parts[-1]}"
        return run_id
    except Exception:
        # Fallback: use current timestamp
        return datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")


# COMMAND ----------

# ── Step 5: Helper — query events for a run (useful for debugging) ─────────────
def show_run_log(run_id: str):
    """
    Display all events for a given run_id.
    Useful for debugging a specific run from a notebook.

    Usage:
        show_run_log("2026-06-20_06-00-00")
    """
    spark.sql(f"""
        SELECT
            created_at,
            task_name,
            event_type,
            rows_affected,
            message
        FROM yt_silver.pipeline_events
        WHERE run_id = '{run_id}'
        ORDER BY created_at ASC
    """).show(truncate=80)


print("✅ utils/logger.py loaded — log_event(), log_and_raise(), get_run_id() ready")