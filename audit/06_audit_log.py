# Databricks notebook source
# DBTITLE 1,Import logger and read run_id
# ═══════════════════════════════════════════════════════════════
# LOGGING SETUP
# ═══════════════════════════════════════════════════════════════

import sys

# Add logger module to path (portable across users)
username = dbutils.notebook.entry_point.getDbutils().notebook().getContext().userName().get()
sys.path.append(f"/Workspace/Users/{username}/YT_ELT/utils")

# Import logger functions
from logger_module import log_event, init_logging

# Initialize logging
init_logging()

# Read run_id from setup task (CHANGE 1)
run_id = dbutils.jobs.taskValues.get(
    taskKey="setup",
    key="run_id",
    default="01"
)

# COMMAND ----------

# DBTITLE 1,Check run status and log audit
# Check if any ERROR events occurred in this run
try:
    error_events = spark.sql(f"""
        SELECT COUNT(*) as error_count
        FROM yt_silver.pipeline_events
        WHERE run_id = '{run_id}'
        AND event_type = 'ERROR'
    """).collect()[0][0]
    
    completed_events = spark.sql(f"""
        SELECT COUNT(*) as completed_count
        FROM yt_silver.pipeline_events
        WHERE run_id = '{run_id}'
        AND event_type = 'COMPLETED'
    """).collect()[0][0]
    
    # Determine run status
    if error_events > 0:
        run_status = "PARTIAL"
        message = f"run {run_id} PARTIAL - {error_events} error(s), {completed_events} completed task(s)"
    else:
        run_status = "SUCCESS"
        message = f"run {run_id} SUCCESS - {completed_events} task(s) completed"
    
    # Log audit completion
    log_event(run_id, "audit_log", "COMPLETED", message)
    
    # Display run summary
    print("=" * 60)
    print(f"AUDIT LOG FOR RUN {run_id}")
    print("=" * 60)
    print(f"Status: {run_status}")
    print(f"Completed tasks: {completed_events}")
    print(f"Errors: {error_events}")
    print("=" * 60)
    
    # Show all events for this run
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
    """).show(truncate=False)
    
except Exception as e:
    log_event(run_id, "audit_log", "ERROR", f"Failed to generate audit log: {str(e)}")
    raise

# COMMAND ----------

