# Databricks notebook source
# MAGIC %sql
# MAGIC  select * from yt_silver.videos limit 10  

# COMMAND ----------

# DBTITLE 1,Check channels table
# MAGIC %sql
# MAGIC -- Check channels table data
# MAGIC SELECT * FROM workspace.yt_silver.channels WHERE is_deleted = false

# COMMAND ----------

# DBTITLE 1,Check video view aggregation
# MAGIC %sql
# MAGIC -- Check how videos aggregate
# MAGIC SELECT 
# MAGIC   c.handle,
# MAGIC   c.total_view_count as channel_total_views,
# MAGIC   COUNT(v.video_id) as video_count,
# MAGIC   SUM(v.view_count) as sum_video_views
# MAGIC FROM workspace.yt_silver.channels c
# MAGIC LEFT JOIN workspace.yt_silver.videos v ON c.channel_id = v.channel_id AND v.is_deleted = false
# MAGIC WHERE c.is_deleted = false
# MAGIC GROUP BY c.handle, c.total_view_count

# COMMAND ----------

# DBTITLE 1,Test metric view query for videos
# MAGIC %sql
# MAGIC -- Test how the videos_metrics dataset aggregates
# MAGIC SELECT 
# MAGIC   published_at,
# MAGIC   SUM(view_count) as total_view_count,
# MAGIC   SUM(like_count) as total_like_count,
# MAGIC   SUM(comment_count) as total_comment_count,
# MAGIC   AVG(view_count) as avg_view_count
# MAGIC FROM (
# MAGIC   SELECT 
# MAGIC     v.video_id,
# MAGIC     v.title,
# MAGIC     v.view_count,
# MAGIC     v.like_count,
# MAGIC     v.comment_count,
# MAGIC     v.published_at,
# MAGIC     c.handle
# MAGIC   FROM workspace.yt_silver.videos v
# MAGIC   INNER JOIN workspace.yt_silver.channels c ON v.channel_id = c.channel_id
# MAGIC   WHERE v.is_deleted = false AND c.is_deleted = false
# MAGIC )
# MAGIC GROUP BY published_at

# COMMAND ----------

# DBTITLE 1,Test logger import
# Test if logger module can be imported
import sys
from datetime import datetime, timezone

# Add logger module to path
username = dbutils.notebook.entry_point.getDbutils().notebook().getContext().userName().get()
sys.path.append(f"/Workspace/Users/{username}/YT_ELT/utils")

print(f"Username: {username}")
print(f"Python path: {sys.path[-1]}")

# Try importing
try:
    from logger_module import log_event, log_and_raise, get_run_id, init_logging
    print("✅ Logger imported successfully")
    
    # Try initializing
    init_logging()
    print("✅ Logging initialized")
    
    # Try logging an event
    test_run_id = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
    log_event(test_run_id, "test_task", "STARTED", "Testing logger")
    print("✅ Event logged")
    
except Exception as e:
    print(f"❌ Error: {e}")
    import traceback
    traceback.print_exc()

# COMMAND ----------

