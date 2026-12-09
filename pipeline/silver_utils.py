"""Silver layer: turn new Bronze lines into one clean, typed, deduplicated row per location per hour."""
import pandas as pd

from config import (
    BRONZE_CONTAINER, BRONZE_DIR, FREEZING_F, HOURLY_VARS, LOCAL_TZ, SILVER_CONTAINER, SILVER_DIR,
    SILVER_KEY, SILVER_WATERMARK, WEATHER_CODE_CATEGORIES, WEATHER_CODE_LABELS,
)
from utils import list_paths, read_jsonl, read_parquet, read_watermark, write_parquet


def read_new_bronze(log):
    """Read only the Bronze lines this layer has not processed yet.
    Folders older than the watermark's date and hour are skipped without being opened,
    then each line is kept only if its load_ts is newer than the watermark."""
    wm = read_watermark(SILVER_WATERMARK)
    log.info("Silver watermark (last Bronze load_ts processed): %s", wm.isoformat() if wm else "none")
    wm_date = f"{wm:%Y-%m-%d}" if wm else None
    wm_hr = f"{wm:%H}" if wm else None

    files = []
    for date_dir, is_dir in list_paths(BRONZE_CONTAINER, BRONZE_DIR):
        if not is_dir or "load_date=" not in date_dir:
            continue
        load_date = date_dir.split("load_date=")[1]
        if wm_date and load_date < wm_date:
            continue
        for path, path_is_dir in list_paths(BRONZE_CONTAINER, date_dir, recursive=True):
            if path_is_dir or not path.endswith(".jsonl"):
                continue
            load_hr = path.split("load_hr=")[1][:2]
            if wm_date and load_date == wm_date and load_hr < wm_hr:
                continue
            files.append(path)

    lines = []
    for path in sorted(files):
        lines.extend(read_jsonl(BRONZE_CONTAINER, path))
    if wm:
        lines = [line for line in lines if pd.Timestamp(line["load_ts"]) > wm]
    log.info("Bronze files read: %d | new lines: %d", len(files), len(lines))
    return lines


def flatten(lines):
    """Reshape Open-Meteo's parallel arrays (one list per field) into one row per location per hour."""
    frames = []
    for rec in lines:
        hourly = rec.get("hourly", {})
        if not hourly.get("time"):
            continue
        df = pd.DataFrame({"time": hourly["time"]})
        for var in HOURLY_VARS:
            df[var] = hourly.get(var, [None] * len(df))
        df.insert(0, "location", rec["location"])
        df.insert(1, "latitude", rec.get("latitude"))
        df.insert(2, "longitude", rec.get("longitude"))
        df.insert(3, "elevation_m", rec.get("elevation"))
        df["load_ts"] = rec["load_ts"]
        frames.append(df)
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def clean(df):
    """Fix types, drop forecast hours, keep the newest version of each location-hour,
    convert time to Mountain time, and add the derived columns the dashboard needs."""
    df = df.copy()

    # Types. Numbers are coerced first so an all-empty column in a small batch is still numeric.
    df["time_utc"] = pd.to_datetime(df.pop("time"), utc=True)
    df["load_ts"] = pd.to_datetime(df["load_ts"], utc=True)
    for col in HOURLY_VARS + ["latitude", "longitude", "elevation_m"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["weather_code"] = df["weather_code"].astype("Int64")

    # Keep only hours that had already happened when the data was loaded (no forecast rows).
    df = df[df["time_utc"] <= df["load_ts"]].reset_index(drop=True)

    # A re-fetched hour can come back revised: keep the newest load of each location-hour.
    df = (
        df.sort_values("load_ts")
        .drop_duplicates(subset=SILVER_KEY, keep="last")
        .reset_index(drop=True)
    )

    # Mountain time for the people reading the dashboard; partition keys come from it.
    df["time_local"] = df["time_utc"].dt.tz_convert(LOCAL_TZ)
    df["obs_date"] = df["time_local"].dt.strftime("%Y-%m-%d")
    df["obs_hr"] = df["time_local"].dt.strftime("%H")

    # Derived columns.
    df["weather_desc"] = df["weather_code"].map(WEATHER_CODE_LABELS).fillna("Unknown")
    df["weather_category"] = df["weather_code"].map(WEATHER_CODE_CATEGORIES).fillna("Unknown")
    df["is_freezing"] = (df["temperature_2m"] <= FREEZING_F).fillna(False).astype(bool)
    df["icy_risk"] = (df["is_freezing"] & (df["precipitation"] > 0)).fillna(False).astype(bool)
    df["feels_colder_by_f"] = (df["temperature_2m"] - df["apparent_temperature"]).round(1)

    front = ["location", "time_local", "time_utc", "obs_date", "obs_hr"]
    return df[front + [c for c in df.columns if c not in front]]


def write_silver(df, log):
    """Overwrite only the hour partitions this batch touches.
    For each one: read the existing file, add the new rows, keep the newest version of each
    location-hour, and write the file back. Partitions not in this batch are left alone."""
    touched = 0
    for (obs_date, obs_hr), part in df.groupby(["obs_date", "obs_hr"]):
        path = f"{SILVER_DIR}/obs_date={obs_date}/obs_hr={obs_hr}/part-0.parquet"
        existing = read_parquet(SILVER_CONTAINER, path)
        if existing is not None and not existing.empty:
            part = pd.concat([existing, part], ignore_index=True)
        part = (
            part.sort_values("load_ts")
            .drop_duplicates(subset=SILVER_KEY, keep="last")
            .sort_values(SILVER_KEY)
            .reset_index(drop=True)
        )
        write_parquet(SILVER_CONTAINER, path, part)
        touched += 1
    log.info("Silver partitions written: %d | rows in this batch: %d", touched, len(df))
    return touched
