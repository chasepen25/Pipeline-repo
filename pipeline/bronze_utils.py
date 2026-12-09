"""Bronze layer ask Open-Meteo for every hour since the last successful run and store the raw response."""
from datetime import timedelta

import requests

from config import (
    API_TIMEOUT_SECONDS, API_UNITS, API_URL, BRONZE_CONTAINER, BRONZE_DIR, BRONZE_WATERMARK,
    FIRST_RUN_LOOKBACK_HOURS, HOURLY_VARS, LOCATIONS,
)
from utils import read_watermark, utc_now, write_jsonl


def get_window(log):
    """Work out which hours to request.
    End = the current hour (UTC), so no future forecast hours are ever requested.
    Start = the watermark from the last successful run, so a failed run is backfilled next time.
    On the very first run there is no watermark, so start a fixed number of hours back."""
    end = utc_now().replace(minute=0, second=0, microsecond=0)
    start = read_watermark(BRONZE_WATERMARK)
    if start is None:
        start = end - timedelta(hours=FIRST_RUN_LOOKBACK_HOURS)
        log.info("No Bronze watermark yet; first run looks back %d hours", FIRST_RUN_LOOKBACK_HOURS)
    log.info("Start time (watermark): %s | end time: %s", start.isoformat(), end.isoformat())
    return start, end


def call_api(start, end, load_time, log):
    """makes one api reqwuest grabs all 8 cities together
    Times are requested in GMT so no confusion Silver converts to Mountain time.
    no change in data here just tag each citys record with its name and load time."""
    params = {
        "latitude": ",".join(str(lat) for _, lat, _ in LOCATIONS),
        "longitude": ",".join(str(lon) for _, _, lon in LOCATIONS),
        "hourly": ",".join(HOURLY_VARS),
        "timezone": "GMT",
        "start_hour": start.strftime("%Y-%m-%dT%H:%M"),
        "end_hour": end.strftime("%Y-%m-%dT%H:%M"),
        **API_UNITS,
    }
    response = requests.get(API_URL, params=params, timeout=API_TIMEOUT_SECONDS)
    response.raise_for_status()
    data = response.json()

    # Open Meteo returns a list when we ask for multiple cities, and just one object if we only ask for one
    if isinstance(data, dict):
        data = [data]
    if len(data) != len(LOCATIONS):
        raise ValueError(f"Expected {len(LOCATIONS)} locations from the API, got {len(data)}")

    load_ts = load_time.isoformat(timespec="seconds")
    records = [
        {"location": name, "load_ts": load_ts, **raw}
        for (name, _, _), raw in zip(LOCATIONS, data)
    ]
    hours = len(records[0].get("hourly", {}).get("time", []))
    log.info("Records returned: %d locations x %d hours = %d rows", len(records), hours, len(records) * hours)
    return records


def write_bronze(records, load_time, log):
    """Saves this run's data as a new file in the folder for the date and hour it was loaded. 
    The file name includes the exact run time, down to the second, so two runs in the same hour 
    each get their own file and don't overwrite each other."""
    path = (
        f"{BRONZE_DIR}/load_date={load_time:%Y-%m-%d}/load_hr={load_time:%H}/"
        f"weather_{load_time:%H%M%S}.jsonl"
    )
    write_jsonl(BRONZE_CONTAINER, path, records)
    log.info("File written: %s/%s", BRONZE_CONTAINER, path)
    return path
