"""
YT_ELT Pipeline Logger Module
==============================
Centralized logging for all pipeline notebooks.

Usage in notebooks:
    imporpt sys
    username = dbutils.notebook.entry_point.getDbutils().notebook().getContext().userName().get()
    sys.path.append(f"/Workspace/Users/{username}/YT_ELT/utils")
    from logger_module import log_event, log_and_raise, get_run_id, init_logging
    
    # Initialize logging (creates table if needed)
    init_logging()
    
    # Use logging functions
    run_id = get_run_id(source_file)
    log_event(run_id, "task_name", "STARTED", "Starting task")
"""

from pyspark.sql import SparkSession
from datetime import datetime, timezone

# Get or create Spark session
spark = SparkSession.builder.getOrCreate()


def init_logging():
    """
    Create the pipeline_events table if it doesn't exist.
    Call this once at the start of each notebook.
    """
    spark.sql("""
        CREATE TABLE IF NOT EXISTS yt_silver.pipeline_events (
            run_id          STRING,
            task_name       STRING,
            event_type      STRING,
            message         STRING,
            rows_affected   INTEGER,
            created_at      TIMESTAMP
        )
        USING DELTA
        TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
        COMMENT 'Pipeline event log — audit + errors combined'
    """)
    print("✅ Pipeline logging initialized")


def log_event(run_id: str, task_name: str, event_type: str, message: str, rows_affected: int = None):
    """
    Write one event row to yt_silver.pipeline_events.
    
    Parameters:
        run_id        : source_file timestamp e.g. '2026-06-20_06-00-00'
        task_name     : name of the notebook/task e.g. 'load_bronze_channels'
        event_type    : STARTED | COMPLETED | ERROR | FAILED | SKIPPED
        message       : human readable detail
        rows_affected : optional count of rows affected
    
    Usage:
        log_event(run_id, "load_bronze_channels", "STARTED", "Reading channels JSON")
        log_event(run_id, "load_bronze_channels", "COMPLETED", "1 row ingested", rows_affected=1)
    """
    try:
        # Use SQL INSERT to avoid DataFrame type inference issues
        current_ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        
        # Escape single quotes in message for SQL
        safe_message = str(message)[:1000].replace("'", "''")
        
        spark.sql(f"""
            INSERT INTO yt_silver.pipeline_events 
            VALUES (
                '{run_id}',
                '{task_name}',
                '{event_type}',
                '{safe_message}',
                {rows_affected if rows_affected is not None else 'NULL'},
                CAST('{current_ts}' AS TIMESTAMP)
            )
        """)
        
        # Print to notebook logs
        symbol = {
            "STARTED": "▶",
            "COMPLETED": "✅",
            "ERROR": "❌",
            "FAILED": "💀",
            "SKIPPED": "⏭"
        }.get(event_type, "•")
        
        rows_str = f" | rows: {rows_affected}" if rows_affected is not None else ""
        print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] "
              f"{symbol} {task_name.upper()} — {event_type}{rows_str} — {message}")
    
    except Exception as log_err:
        # Logger must never crash the pipeline
        print(f"[LOGGER ERROR] Could not write to pipeline_events: {log_err}")
        print(f"[ORIGINAL EVENT] {run_id} | {task_name} | {event_type} | {message}")


def log_and_raise(run_id: str, task_name: str, error: Exception, message: str = None):
    """
    Log an ERROR event to pipeline_events AND re-raise the exception.
    
    Usage:
        try:
            # your code
        except Exception as e:
            log_and_raise(run_id, "load_bronze_videos", e)
    """
    error_message = message or str(error)
    log_event(run_id, task_name, "ERROR", error_message)
    raise error


def get_run_id(source_file: str) -> str:
    """
    Extract run_id from source_file name.
    
    source_file : '@handle_channels_2026-06-20_19-41-48.json'
    run_id      : '2026-06-20_19-41-48'
    
    Falls back to current timestamp if parsing fails.
    """
    try:
        # Extract timestamp from filename pattern: anything_YYYY-MM-DD_HH-MM-SS.json
        parts = source_file.replace(".json", "").split("_")
        run_id = f"{parts[-3]}_{parts[-2]}_{parts[-1]}"
        return run_id
    except Exception:
        # Fallback: use current timestamp
        return datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")


def show_run_log(run_id: str):
    """
    Display all events for a given run_id.
    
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
