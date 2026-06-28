# Databricks notebook source
# DBTITLE 1,Create Silver Channels Table
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS yt_silver.channels (
# MAGIC   channel_id         STRING PRIMARY KEY,
# MAGIC   channel_name       STRING,
# MAGIC   handle             STRING,
# MAGIC   subscriber_count   INTEGER,
# MAGIC   total_view_count   BIGINT,
# MAGIC   video_count        INTEGER,
# MAGIC   channel_created_at TIMESTAMP,
# MAGIC   is_deleted         BOOLEAN DEFAULT FALSE,
# MAGIC   deleted_at         TIMESTAMP,
# MAGIC   first_seen_at      TIMESTAMP,
# MAGIC   last_updated_at    TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
# MAGIC COMMENT 'Silver channels table - latest state per channel, upserted from Bronze';

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from yt_silver.channels

# COMMAND ----------

