"""
gold_utils.py
Functions used only by the Gold layer.
"""

from datetime import timedelta

import pandas as pd

import config
import utils

log = utils.get_logger("gold")

# Columns kept in the city-hour weather event table for dashboard filtering.
HOURLY_COLUMNS = [
    "location",
    "time_local",
    "obs_date",
    "obs_hr",
    "temperature_2m",
    "relative_humidity_2m",
    "dew_point_2m",
    "apparent_temperature",
    "precipitation_probability",
    "precipitation",
    "rain",
    "snowfall",
    "weather_code",
    "weather_desc",
    "weather_category",
    "pressure_msl",
    "surface_pressure",
    "cloud_cover",
    "visibility",
    "wind_speed_10m",
    "wind_direction_10m",
    "wind_gusts_10m",
    "is_freezing",
    "icy_risk",
    "feels_colder_by_f",
]
EVENT_COLUMNS = [
    "location",
    "time_local",
    "obs_date",
    "obs_hr",
    "temperature_2m",
    "apparent_temperature",
    "relative_humidity_2m",
    "precipitation_probability",
    "precipitation",
    "rain",
    "snowfall",
    "wind_speed_10m",
    "wind_gusts_10m",
    "weather_code",
    "weather_desc",
    "weather_category",
    "is_freezing",
    "icy_risk",
    "feels_colder_by_f",
]


def build_city_hourly_weather(s):
    """Keep one hourly weather record for each Utah city."""
    hourly = s[HOURLY_COLUMNS].copy()

    return hourly.sort_values(
        ["location", "time_local"]
    ).reset_index(drop=True)


def days_to_rebuild():
    """Return today and the previous rebuild days using Mountain Time."""
    today = pd.Timestamp.now(tz=config.LOCAL_TZ).date()
    days = [
        (today - timedelta(days=i)).strftime("%Y-%m-%d")
        for i in range(config.GOLD_REBUILD_DAYS)
    ]
    log.info("Rebuilding Gold for %s", days)
    return days


def read_silver(days):
    """Read every Silver Parquet file belonging to the requested observation dates."""
    frames = []

    # List all Silver files so we can select only the dates being rebuilt.
    paths = utils.list_paths(
        config.SILVER_CONTAINER,
        config.SILVER_DIR,
        recursive=True,
    )

    for path, is_dir in paths:
        if is_dir or not path.endswith(".parquet"):
            continue

        # Extract the Mountain Time date from the partition folder.
        date_parts = [
            part.split("=", 1)[1]
            for part in path.split("/")
            if part.startswith("obs_date=")
        ]

        if not date_parts or date_parts[0] not in days:
            continue

        # Read this individual Parquet file from the Silver container.
        df = utils.read_parquet(config.SILVER_CONTAINER, path)

        if df is not None and not df.empty:
            frames.append(df)

    if not frames:
        log.info("No Silver data found for the requested dates.")
        return pd.DataFrame()

    silver = pd.concat(frames, ignore_index=True)
    log.info("Read %d Silver rows", len(silver))
    return silver


# ---------- One function per Gold table. Each takes one day of Silver, returns one DataFrame ----------
def build_city_daily_summary(s):
    """Summarize daily weather conditions for each Utah city."""
    daily = s.groupby(["obs_date", "location"], as_index=False).agg(
        observation_count=("temperature_2m", "count"),
        avg_temperature_f=("temperature_2m", "mean"),
        min_temperature_f=("temperature_2m", "min"),
        max_temperature_f=("temperature_2m", "max"),
        avg_apparent_temperature_f=("apparent_temperature", "mean"),
        total_precipitation_in=("precipitation", "sum"),
        total_rain_in=("rain", "sum"),
        total_snowfall_in=("snowfall", "sum"),
        max_wind_gust_mph=("wind_gusts_10m", "max"),
        avg_wind_speed_mph=("wind_speed_10m", "mean"),
        freezing_hours=("is_freezing", "sum"),
        icy_risk_hours=("icy_risk", "sum"),
    )

    return daily.sort_values(["obs_date", "location"]).reset_index(drop=True)




def build_city_weather_events(s):
    """Identify city-hour observations with weather conditions worth highlighting."""
    events = s.copy()

    events["is_snowing"] = events["snowfall"].fillna(0) > 0
    events["is_raining"] = events["rain"].fillna(0) > 0
    events["is_thunderstorm"] = events["weather_category"].eq("Thunderstorm")
    events["is_foggy"] = events["weather_category"].eq("Fog")

    # Keep observations that have at least one notable weather condition.
    mask = (
        events["is_freezing"].fillna(False)
        | events["icy_risk"].fillna(False)
        | events["is_snowing"]
        | events["is_raining"]
        | events["is_thunderstorm"]
        | events["is_foggy"]
    )

    event_columns = EVENT_COLUMNS + [
        "is_snowing",
        "is_raining",
        "is_thunderstorm",
        "is_foggy",
    ]

    return events.loc[mask, event_columns].sort_values(
        ["location", "time_local"]
    ).reset_index(drop=True)

BUILDERS = {
    "city_hourly_weather": build_city_hourly_weather,
    "city_daily_summary": build_city_daily_summary,
    "city_weather_events": build_city_weather_events,
}


def write_day(day, s):
    """Build every Gold table for one day and overwrite that day's partition."""
    for table in config.GOLD_TABLES:
        df = BUILDERS[table](s)

        # Save the table using the observation date partition.
        path = f"{table}/obs_date={day}/part-0.parquet"

        utils.write_parquet(config.GOLD_CONTAINER, path, df)
        log.info("Wrote %d rows to %s", len(df), path)



def export_csvs():
    """Combine Gold Parquet partitions into one CSV per table for Tableau."""
    for table in config.GOLD_TABLES:
        frames = []

        paths = utils.list_paths(
            config.GOLD_CONTAINER,
            table,
            recursive=True,
        )

        for path, is_dir in paths:
            if is_dir or not path.endswith(".parquet"):
                continue

            df = utils.read_parquet(config.GOLD_CONTAINER, path)

            if df is not None and not df.empty:
                frames.append(df)

        if not frames:
            log.warning("No Gold Parquet data found for %s; skipping CSV export.", table)
            continue

        full = pd.concat(frames, ignore_index=True)

        # Make Mountain Time explicit in CSV exports.
        if "time_local" in full.columns:
            full["time_local"] = pd.to_datetime(
                full["time_local"]
            ).dt.strftime("%Y-%m-%d %H:%M:%S %Z")

        csv_path = f"{config.GOLD_TABLEAU_DIR}/{table}.csv"

        utils.write_csv(config.GOLD_CONTAINER, csv_path, full)
        log.info("Exported %d rows to %s", len(full), csv_path)
