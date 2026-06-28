# YT_ELT — YouTube Analytics ELT Pipeline

> End-to-end data engineering pipeline built on **Databricks Community Edition** that collects YouTube channel and video statistics via the YouTube Data API v3, stores raw data in a Bronze Delta layer, transforms it into a clean Silver layer, and logs every pipeline event for full observability.

---

## Architecture

```
YouTube Data API v3
        ↓
┌───────────────────────────────────┐
│           EXTRACT                 │
│  01_extract_youtube_api.py        │
│  reads input.txt → calls API      │
│  saves raw JSON to data/          │
└───────────────┬───────────────────┘
                ↓
        data/channels/*.json
        data/videos/*.json
                ↓
┌───────────────────────────────────┐
│             LOAD                  │
│  02_load_bronze_channels.py       │
│  03_load_bronze_videos.py         │
│  JSON → append to Bronze Delta    │
└───────────────┬───────────────────┘
                ↓
┌───────────────────────────────────┐
│         yt_bronze (Delta)         │
│  channels  │  videos              │
│  append-only · full history       │
└───────────────┬───────────────────┘
                ↓
┌───────────────────────────────────┐
│           TRANSFORM               │
│  04_transform_silver_channels.py  │
│  05_transform_silver_videos.py    │
│  dedup → quarantine → MERGE       │
│  → scoped soft delete             │
└───────────────┬───────────────────┘
                ↓
┌───────────────────────────────────┐
│         yt_silver (Delta)         │
│  channels  │  videos              │
│  always latest state · upserted   │
└───────────────┬───────────────────┘
                ↓
┌───────────────────────────────────┐
│             AUDIT                 │
│  06_audit_log.py                  │
│  → yt_silver.pipeline_events      │
└───────────────────────────────────┘
```

---

## Project Structure

```
YT_ELT/
│
├── config/
│   └── input.txt                    # Channel handles to scrape (@handle per line)
│
├── data/                            # Raw JSON landing zone (append-only)
│   ├── channels/
│   │   └── @handle_channels_YYYY-MM-DD_HH-MM-SS.json
│   └── videos/
│       └── @handle_videos_YYYY-MM-DD_HH-MM-SS.json
│
├── ddl_model/                       # DDL definitions (auto-run by 00_setup.py)
│   ├── schemas/
│   │   ├── yt_bronze.sql
│   │   └── yt_silver.sql
│   └── tables/
│       ├── yt_bronze.channels.sql
│       ├── yt_bronze.videos.sql
│       ├── yt_silver.channels.sql
│       └── yt_silver.videos.sql
│
├── utils/
│   └── logger                       # Shared log_event(), log_and_raise()
│
├── extract/
│   └── 01_extract_youtube_api       # Calls YouTube API, saves JSON
│
├── load/
│   ├── 02_load_bronze_channels      # JSON → yt_bronze.channels
│   └── 03_load_bronze_videos        # JSON → yt_bronze.videos
│
├── transform/
│   ├── 04_transform_silver_channels # MERGE → yt_silver.channels
│   └── 05_transform_silver_videos   # MERGE → yt_silver.videos
│
├── audit/
│   └── 06_audit_log                 # Run summary → yt_silver.pipeline_events
│
└── 00_setup.py                      # Self-bootstrapping: creates schemas + tables
```

---

## Delta Tables

### Bronze (append-only)

| Table | Description |
|---|---|
| `yt_bronze.channels` | Raw channel stats per ingestion run |
| `yt_bronze.videos` | Raw video stats per ingestion run |

### Silver (latest state)

| Table | Description |
|---|---|
| `yt_silver.channels` | Upserted channel stats — always current |
| `yt_silver.videos` | Upserted video stats — always current |
| `yt_silver.pipeline_events` | Combined audit + error log, one row per event |

### Silver Upsert Logic

```
IF channel/video exists  → UPDATE stats
IF channel/video is new  → INSERT
IF channel/video deleted → soft delete (is_deleted = TRUE)
```

Soft delete for videos is **scoped per channel** — videos are only marked deleted if their parent channel was present in today's batch. Absence of a channel from a batch does not trigger deletion of its videos.

---

## Pipeline Observability

Every task writes structured events to `yt_silver.pipeline_events`:

```
run_id | task_name              | event_type | message                    | created_at
-------|------------------------|------------|----------------------------|------------
01     | setup                  | STARTED    | Bootstrap starting          | 06:00:01
01     | setup                  | COMPLETED  | 2 schemas, 6 tables ready  | 06:00:08
01     | extract_youtube_api    | STARTED    | 2 channels loaded           | 06:00:09
01     | extract_youtube_api    | COMPLETED  | JSON saved to data/         | 06:00:41
01     | load_bronze_channels   | COMPLETED  | 2 rows ingested             | 06:01:02
01     | load_bronze_videos     | COMPLETED  | 47 rows ingested            | 06:01:28
01     | transform_silver_channels | COMPLETED | merged=2, deleted=0      | 06:01:55
01     | transform_silver_videos   | COMPLETED | merged=47, deleted=0     | 06:02:18
01     | audit_log              | COMPLETED  | run 01 SUCCESS             | 06:02:31
```

Query all errors across runs:
```sql
SELECT run_id, task_name, message, created_at
FROM yt_silver.pipeline_events
WHERE event_type = 'ERROR'
ORDER BY created_at DESC
```

---

## Databricks Workflow

```
Job name  : yt_youtube_pipeline
Schedule  : Daily 6:00 AM UTC
Trigger   : Scheduled + manual Run now

Task chain (sequential):
  00_setup
      ↓
  01_extract_youtube_api       retries: 2 · wait: 5 min
      ↓
  02_load_bronze_channels      retries: 1 · wait: 1 min
      ↓
  03_load_bronze_videos        retries: 2 · wait: 5 min
      ↓
  04_transform_silver_channels retries: 1 · wait: 1 min
      ↓
  05_transform_silver_videos   retries: 1 · wait: 1 min
      ↓
  06_audit_log                 retries: 0 · Run if: ALL DONE
```

`audit_log` runs regardless of upstream success or failure — always produces a run record.

---

## Setup & Configuration

### 1. Add YouTube channels

Edit `config/input.txt` — one `@handle` per line:

```
@nasa
@mrbeast
# @inactivechannel   ← comment out to skip
```

### 2. Store YouTube API key in Databricks Secrets

Run this **once** in any Databricks notebook cell:

```python
ctx   = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
token = ctx.apiToken().get()
host  = ctx.apiUrl().get()

import requests
requests.post(
    f"{host}/api/2.0/secrets/put",
    headers = {"Authorization": f"Bearer {token}"},
    json    = {
        "scope"        : "yt-pipeline",
        "key"          : "youtube-api-key",
        "string_value" : "YOUR_API_KEY_HERE"
    }
)
```

### 3. Run setup notebook

Run `00_setup.py` once. It will:
- Create `yt_bronze` and `yt_silver` schemas
- Create all Delta tables from DDL files
- Skip anything that already exists

### 4. Trigger the pipeline

```
Databricks UI → Workflows → yt_youtube_pipeline → Run now
```

Or wait for the daily 6AM UTC schedule.

---

## Key Engineering Patterns

| Pattern | Implementation |
|---|---|
| **Idempotency** | `source_file` timestamp checked before Bronze load — re-running same batch is safe |
| **Medallion architecture** | Bronze (raw) → Silver (clean) with clear separation of concerns |
| **Soft delete** | `is_deleted` flag instead of hard delete — preserves history |
| **Quarantine** | Invalid rows captured before MERGE — bad data never reaches Silver |
| **Ingest ID sync** | Null placeholder row written to videos if API returns no videos |
| **Sequential run_id** | Auto-incremented from `pipeline_events` — no counter table needed |
| **Scoped delete** | Video deletion scoped to channels scraped today — no false deletes |
| **Config driven** | `input.txt` for channels, Databricks Secrets for API key |
| **Self-bootstrapping** | `00_setup.py` reads DDL filenames — zero manual table setup |
| **Single event log** | `pipeline_events` combines audit + errors — one table for observability |

---

## Requirements

| Requirement | Detail |
|---|---|
| Platform | Databricks Community Edition |
| Storage | Delta Lake (managed tables, no external storage) |
| API | YouTube Data API v3 (free tier, 10,000 units/day quota) |
| Language | Python (PySpark) |
| Secrets | Databricks Secrets (scope: `yt-pipeline`) |



## Author

Built by **Sohel Tarafdar** as a data engineering portfolio project.

- Pipeline: Databricks Community Edition
- Data source: YouTube Data API v3
- Stack: Python · PySpark · Delta Lake · Databricks Workflows