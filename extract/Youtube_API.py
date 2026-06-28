# Databricks notebook source
# DBTITLE 1,Import logger and read run_id from setup task
# ═══════════════════════════════════════════════════════════════
# LOGGING SETUP
# ═══════════════════════════════════════════════════════════════

import sys
from datetime import datetime, timezone

# Add logger module to path (portable across users)
username = dbutils.notebook.entry_point.getDbutils().notebook().getContext().userName().get()
sys.path.append(f"/Workspace/Users/{username}/YT_ELT/utils")

# Import logger functions
from logger_module import log_event, log_and_raise, init_logging

# Initialize logging (creates table if needed)
init_logging()

# Read run_id from setup task (CHANGE 1)
# When running interactively (not in a job), default to "01"
try:
    run_id = dbutils.jobs.taskValues.get(
        taskKey="setup",
        key="run_id",
        debugValue="01"  # Used when running outside job context
    )
except Exception:
    run_id = "01"

# COMMAND ----------

# DBTITLE 1,Extract YouTube API data with input.txt and secrets
"""
extract_bronze.py
─────────────────
Extracts YouTube channel + video data for multiple channels
and saves raw JSON files to the Bronze layer.

Output structure:
    bronze/
    ├── channels/
    │   └── channels_2024-01-15.json       ← one file per run (all channels)
    └── videos/
        └── videos_2024-01-15.json         ← one file per run (all videos)

Usage:
    python extract_bronze.py
"""

import requests
import json
import os
import re
from datetime import date, datetime, timezone


# ─────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────

# Read API key from file (Community Edition - no Secrets API support)
username = spark.sql("SELECT current_user()").collect()[0][0]
api_key_path = f"/Workspace/Users/{username}/YT_ELT/config/api_key.txt"

try:
    with open(api_key_path, "r") as f:
        API_KEY = f.read().strip()
    if not API_KEY or API_KEY == "YOUR_YOUTUBE_API_KEY_HERE":
        raise ValueError("API key not configured")
except FileNotFoundError:
    log_event(run_id, "extract_youtube_api", "ERROR",
              f"api_key.txt not found at {api_key_path}")
    raise
except ValueError as e:
    log_event(run_id, "extract_youtube_api", "ERROR",
              f"Invalid API key in api_key.txt: {str(e)}")
    raise

# Read channel list from input.txt (CHANGE 2)
input_path = f"/Workspace/Users/{username}/YT_ELT/config/input.txt"

try:
    with open(input_path, "r") as f:
        lines = f.readlines()
    
    CHANNELS = [
        line.strip()
        for line in lines
        if line.strip()
        and not line.strip().startswith("#")
    ]
except FileNotFoundError:
    log_event(run_id, "extract_youtube_api", "ERROR",
              f"input.txt not found at {input_path}")
    raise

# Validate channel list
if not CHANNELS:
    log_event(run_id, "extract_youtube_api", "ERROR",
              "input.txt is empty or all lines commented out")
    raise ValueError("No channels to process")

log_event(run_id, "extract_youtube_api", "STARTED",
          f"input.txt loaded — {len(CHANNELS)} channels: {CHANNELS}")

MAX_RESULTS = 50                            # YouTube API max per page

# Get current username dynamically for portable path
username = dbutils.notebook.entry_point.getDbutils().notebook().getContext().userName().get()
BRONZE_PATH = f"/Workspace/Users/{username}/YT_ELT/data"      # root folder for raw JSON output


# ─────────────────────────────────────────────
# STEP 1 — Get channel metadata + playlist ID
# ─────────────────────────────────────────────
def get_channel_info(handle: str) -> dict:
    """
    Calls /channels with forHandle to get:
      - channel_id
      - channel_name
      - handle
      - subscriber_count
      - total_view_count
      - video_count
      - channel_created_at
      - uploads_playlist_id  (used internally for step 2)
    """
    url = "https://youtube.googleapis.com/youtube/v3/channels"
    params = {
        "part"      : "id,snippet,statistics,contentDetails",
        "forHandle" : handle,
        "key"       : API_KEY,
    }

    response = requests.get(url, params=params)
    response.raise_for_status()
    data = response.json()

    if not data.get("items"):
        raise ValueError(f"No channel found for handle: {handle}")

    item       = data["items"][0]
    snippet    = item["snippet"]
    statistics = item["statistics"]
    uploads    = item["contentDetails"]["relatedPlaylists"]["uploads"]

    return {
        # ── fields for bronze.channels ──
        "channel_id"          : item["id"],
        "channel_name"        : snippet["title"],
        "handle"              : snippet.get("customUrl", handle),
        "subscriber_count"    : int(statistics.get("subscriberCount", 0)),
        "total_view_count"    : int(statistics.get("viewCount", 0)),
        "video_count"         : int(statistics.get("videoCount", 0)),
        "channel_created_at"  : snippet.get("publishedAt"),
        # ── internal use only (not saved to bronze) ──
        "_uploads_playlist_id": uploads,
    }


# ─────────────────────────────────────────────
# STEP 2 — Get all video IDs from uploads playlist
# ─────────────────────────────────────────────
def get_all_video_ids(playlist_id: str) -> list[str]:
    """
    Paginates through the uploads playlist to collect
    every video ID. Costs 1 quota unit per page.
    """
    video_ids  = []
    page_token = None
    page       = 1

    while True:
        url = "https://youtube.googleapis.com/youtube/v3/playlistItems"
        params = {
            "part"       : "contentDetails",
            "playlistId" : playlist_id,
            "maxResults" : MAX_RESULTS,
            "key"        : API_KEY,
        }
        if page_token:
            params["pageToken"] = page_token

        response = requests.get(url, params=params)
        response.raise_for_status()
        data = response.json()

        for item in data.get("items", []):
            video_ids.append(item["contentDetails"]["videoId"])

        print(f"      Page {page} → {len(video_ids)} IDs collected so far")

        page_token = data.get("nextPageToken")
        if not page_token:
            break

        page += 1

    return video_ids


# ─────────────────────────────────────────────
# STEP 3 — Batch fetch video stats (50 per call)
# ─────────────────────────────────────────────
def get_video_stats(video_ids: list[str], channel_id: str) -> list[dict]:
    """
    Splits video_ids into batches of 50 and fetches
    snippet + statistics + contentDetails for each batch.
    Saves everything RAW — no transformation here.
    """
    all_videos = []

    # Split into batches of 50
    batches = [
        video_ids[i : i + MAX_RESULTS]
        for i in range(0, len(video_ids), MAX_RESULTS)
    ]

    for batch_num, batch in enumerate(batches, start=1):
        print(f"      Batch {batch_num}/{len(batches)} → fetching {len(batch)} videos")

        url = "https://youtube.googleapis.com/youtube/v3/videos"
        params = {
            "part" : "snippet,statistics,contentDetails",
            "id"   : ",".join(batch),
            "key"  : API_KEY,
        }

        response = requests.get(url, params=params)
        response.raise_for_status()
        data = response.json()

        for item in data.get("items", []):
            snippet        = item["snippet"]
            statistics     = item["statistics"]
            content_details = item["contentDetails"]

            # ── Save EVERYTHING raw — no conversion yet ──
            video = {
                "video_id"      : item["id"],
                "channel_id"    : channel_id,               # added for multi-channel support
                "title"         : snippet.get("title"),
                "published_at"  : snippet.get("publishedAt"),
                "duration"      : content_details.get("duration"),   # raw PT12M34S
                "view_count"    : statistics.get("viewCount"),        # raw string from API
                "like_count"    : statistics.get("likeCount"),        # raw string from API
                "comment_count" : statistics.get("commentCount"),     # None if disabled
            }
            all_videos.append(video)

    return all_videos


# ─────────────────────────────────────────────
# STEP 4 — Save raw JSON to Bronze layer
# ─────────────────────────────────────────────
def save_bronze(data: list[dict], folder: str, filename: str) -> str:
    """
    Saves a list of dicts as a raw JSON file in the bronze folder.
    Returns the file path.
    """
    os.makedirs(folder, exist_ok=True)
    file_path = os.path.join(folder, filename)

    with open(file_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=4, ensure_ascii=False)

    return file_path


# ─────────────────────────────────────────────
# MAIN — orchestrates all steps
# ─────────────────────────────────────────────
def main():
    today        = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")  # e.g. "2024-01-15_13-45-22"
    ingested_at  = datetime.now(timezone.utc).isoformat()

    all_channels = []
    all_videos   = []

    for handle in CHANNELS:
        print(f"\n{'─'*50}")
        print(f"  Processing: {handle}")
        print(f"{'─'*50}")

        # Step 1 — channel metadata
        print("  [1/3] Fetching channel info...")
        channel_info = get_channel_info(handle)
        playlist_id  = channel_info.pop("_uploads_playlist_id")  # internal, don't save
        channel_info["ingested_at"] = ingested_at                # add audit timestamp
        all_channels.append(channel_info)
        print(f"        Channel : {channel_info['channel_name']}")
        print(f"        Videos  : {channel_info['video_count']}")
        print(f"        Subs    : {channel_info['subscriber_count']:,}")

        # Step 2 — get all video IDs
        print("  [2/3] Collecting video IDs...")
        video_ids = get_all_video_ids(playlist_id)
        print(f"        Total IDs collected: {len(video_ids)}")

        # Step 3 — fetch video stats in batches
        print("  [3/3] Fetching video stats in batches of 50...")
        videos = get_video_stats(video_ids, channel_info["channel_id"])
        for v in videos:
            v["ingested_at"] = ingested_at                       # add audit timestamp
        all_videos.extend(videos)
        print(f"        Videos fetched: {len(videos)}")

    # Step 4 — save to bronze
    print(f"\n{'─'*50}")
    print("  Saving to Bronze layer...")

    channels_path = save_bronze(
        data     = all_channels,
        folder   = os.path.join(BRONZE_PATH, "channels"),
        filename = f"{handle}_channels_{today}.json",
    )

    videos_path = save_bronze(
        data     = all_videos,
        folder   = os.path.join(BRONZE_PATH, "videos"),
        filename = f"{handle}_videos_{today}.json",
    )

    print(f"  Channels saved → {channels_path}  ({len(all_channels)} records)")
    print(f"  Videos saved   → {videos_path}  ({len(all_videos)} records)")
    print(f"{'─'*50}\n")


# ═══════════════════════════════════════════════════════════════
if __name__ == "__main__":
    try:
        # Call main function
        main()
        
        # Count channels and videos processed
        channels_count = len(all_channels) if 'all_channels' in dir() else 0
        videos_count = len(all_videos) if 'all_videos' in dir() else 0
        
        log_event(run_id, "extract_youtube_api", "COMPLETED",
                  f"{len(CHANNELS)} channels fetched",
                  rows_affected=channels_count)
        
        # Set task values for downstream tasks
        dbutils.jobs.taskValues.set(key="api_status", value="SUCCESS")
        dbutils.jobs.taskValues.set(key="channels_found", value=channels_count)
        dbutils.jobs.taskValues.set(key="videos_found", value=videos_count)
        
    except Exception as e:
        dbutils.jobs.taskValues.set(key="api_status", value="FAILED")
        log_and_raise(run_id, "extract_youtube_api", e)

# COMMAND ----------

