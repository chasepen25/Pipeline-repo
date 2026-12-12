
"""
silver_utils.py
Functions used only by the Silver layer.

Flatten Bronze Open-Meteo JSON into clean, hourly weather records.
"""

from datetime import timedelta

import pandas as pd

import config
import utils

log = utils.get_logger("silver")


# ---------- processing window ----------

def get_processing_window():
    """Determine the UTC window Silver needs to process."""
    end_hour = utils.utc_now().replace(
        minute=0, second=0, microsecond=0
    )

    watermark = utils.read_watermark(config.SILVER_WATERMARK)

    if watermark is None:
        start_hour = end_hour - timedelta(
            hours=config.FIRST_RUN_LOOKBACK_HOURS
        )
        log.info("No Silver watermark. Starting with initial lookback.")
    else:
        start_hour = pd.Timestamp(watermark).to_pydatetime()

        if start_hour.tzinfo is None:
            start_hour = start_hour.replace(tzinfo=end_hour.tzinfo)

        start_hour = start_hour.replace(
            minute=0, second=0, microsecond=0
        )

    log.info(
        "Silver processing window: %s through %s",
        start_hour,
        end_hour,
    )

    return start_hour, end_hour


# ---------- Bronze reading ----------

def read_bronze_window(start_hour, end_hour):
    """Read Bronze JSONL files containing timestamps in the processing window."""
    paths = utils.list_paths(
        config.BRONZE_CONTAINER,
        config.BRONZE_DIR,
        recursive=True,
    )

    rows = []

    for path, is_directory in paths:
        if is_directory or not path.endswith(".jsonl"):
            continue

        records = utils.read_jsonl(
            config.BRONZE_CONTAINER,
            path,
        )

        for record in records:
            hourly = record.get("hourly") or {}
            times = hourly.get("time") or []

            if not times:
                continue

            timestamps = pd.to_datetime(
                times,
                errors="coerce",
                utc=True,
            )

            in_window = (
                (timestamps >= pd.Timestamp(start_hour))
                & (timestamps <= pd.Timestamp(end_hour))
            ).any()

            if in_window:
                rows.append(record)

    raw = pd.DataFrame(rows)

    log.info("Read %d Bronze city records", len(raw))

    return raw


# ---------- flattening ----------

def flatten(raw):
    """Convert each city's hourly arrays into individual hourly rows."""
    if raw.empty:
        return pd.DataFrame()

    frames = []

    for _, record in raw.iterrows():
        hourly = record.get("hourly")

        if not isinstance(hourly, dict):
            continue

        times = hourly.get("time") or []

        if not times:
            continue

        data = {"time_utc": times}

        for column in config.HOURLY_VARS:
            values = hourly.get(column)

            if values is None:
                data[column] = [None] * len(times)
            elif len(values) == len(times):
                data[column] = values
            else:
                raise ValueError(
                    f"Hourly array length mismatch for "
                    f"{record.get('location')}: {column}"
                )

        hourly_df = pd.DataFrame(data)

        hourly_df["location"] = record.get("location")
        hourly_df["latitude"] = record.get("latitude")
        hourly_df["longitude"] = record.get("longitude")
        hourly_df["elevation"] = record.get("elevation")
        hourly_df["load_ts"] = record.get("load_ts")

        frames.append(hourly_df)

    if not frames:
        return pd.DataFrame()

    df = pd.concat(frames, ignore_index=True)

    log.info("Flattened to %d hourly rows", len(df))

    return df


# ---------- cleaning ----------

def clean(df, start_hour, end_hour):
    """Standardize timestamps and types, and keep only the requested hours."""
    if df.empty:
        return df

    df = df.copy()

    df["time_utc"] = pd.to_datetime(
        df["time_utc"],
        errors="coerce",
        utc=True,
    )

    df["load_ts"] = pd.to_datetime(
        df["load_ts"],
        errors="coerce",
        utc=True,
    )

    df = df.dropna(subset=["location", "time_utc"])

    start = pd.Timestamp(start_hour)
    end = pd.Timestamp(end_hour)

    # End hour is inclusive because Bronze requests it inclusively.
    df = df[
        (df["time_utc"] >= start)
        & (df["time_utc"] <= end)
    ].copy()

    if df.empty:
        return df

    # Convert weather measurements to numeric values.
    numeric_columns = [
        column
        for column in config.HOURLY_VARS
        if column != "weather_code"
    ]

    for column in numeric_columns:
        df[column] = pd.to_numeric(
            df[column],
            errors="coerce",
        )

    df["weather_code"] = pd.to_numeric(
        df["weather_code"],
        errors="coerce",
    ).astype("Int64")

    # Convert UTC timestamps to Mountain Time.
    df["time_local"] = df["time_utc"].dt.tz_convert(
        config.LOCAL_TZ
    )

    # Local-time partition fields.
    df["obs_date"] = df["time_local"].dt.strftime("%Y-%m-%d")
    df["obs_hr"] = df["time_local"].dt.strftime("%H")

    columns = [
        "location",
        "latitude",
        "longitude",
        "elevation",
        "load_ts",
        "time_utc",
        "time_local",
        "obs_date",
        "obs_hr",
    ] + config.HOURLY_VARS

    df = df[columns]

    log.info("Cleaned to %d hourly weather rows", len(df))

    return df


# ---------- deduplication ----------

def dedupe(df):
    """Keep the newest Bronze version of each city and UTC hour."""
    if df.empty:
        return df

    return (
        df.sort_values("load_ts", na_position="first")
        .drop_duplicates(
            subset=config.SILVER_KEY,
            keep="last",
        )
        .reset_index(drop=True)
    )


# ---------- Silver writing ----------

def write_partitions(df):
    """Merge new rows with existing Silver partitions and overwrite Parquet files."""
    if df.empty:
        log.info("No Silver partitions to write.")
        return

    for (obs_date, obs_hr), new_part in df.groupby(
        ["obs_date", "obs_hr"]
    ):
        path = (
            f"{config.SILVER_DIR}/"
            f"obs_date={obs_date}/"
            f"obs_hr={obs_hr}/"
            "part-0.parquet"
        )

        existing = utils.read_parquet(
            config.SILVER_CONTAINER,
            path,
        )

        if existing is not None:
            merged = pd.concat(
                [existing, new_part],
                ignore_index=True,
            )
            merged = dedupe(merged)
        else:
            merged = dedupe(new_part)

        utils.write_parquet(
            config.SILVER_CONTAINER,
            path,
            merged,
        )

        log.info(
            "Wrote %d rows to %s",
            len(merged),
            path,
        )
