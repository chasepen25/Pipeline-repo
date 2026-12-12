
"""
gold_utils.py
Functions used only by the Gold layer.

Build small, dashboard-ready weather tables from Silver data.
Write partitioned Parquet files and flat CSV exports for Tableau.
"""

from datetime import timedelta

import pandas as pd

import config
import utils

log = utils.get_logger("gold")


# ---------- processing window ----------

def days_to_rebuild():
    """Return the previous three complete dates in Mountain Time."""
    today = utils.utc_now().astimezone(
        __import__("zoneinfo").ZoneInfo(config.LOCAL_TZ)
    ).date()

    days = [
        (today - timedelta(days=i)).strftime("%Y-%m-%d")
        for i in range(1, config.GOLD_REBUILD_DAYS + 1)
    ]

    log.info("Rebuilding Gold for dates: %s", days)
    return days


# ---------- Silver reading ----------

def read_silver(fs, days):
    """Read all Silver hourly Parquet files for the dates being rebuilt."""
    frames = []

    for day in days:
        folder = (
            f"{config.SILVER_DIR}/"
            f"obs_date={day}"
        )

        paths = utils.list_paths(
            config.SILVER_CONTAINER,
            folder,
            recursive=True,
        )

        for path, is_directory in paths:
            if is_directory or not path.endswith(".parquet"):
                continue

            df = utils.read_parquet(
                config.SILVER_CONTAINER,
                path,
            )

            if df is not None and not df.empty:
                frames.append(df)

    if not frames:
        log.info("No Silver data found for the rebuild dates.")
        return pd.DataFrame()

    silver = pd.concat(frames, ignore_index=True)

    log.info("Read %d Silver rows", len(silver))

    return silver


# ---------- Gold table builders ----------

def build_city_hourly_temperature(s):
    """Keep one temperature record per city and local hour for the dashboard."""
    result = s[
        ["location", "time_local", "temperature_2m"]
    ].copy()

    result = result.rename(
        columns={"temperature_2m": "temperature_f"}
    )

    result = result.dropna(
        subset=["location", "time_local", "temperature_f"]
    )

    return result.sort_values(
        ["location", "time_local"]
    ).reset_index(drop=True)


def build_weather_event_counts(s):
    """Count hourly records in each weather category by city and local date."""
    result = (
        s.groupby(
            ["location", "obs_date", "weather_category"],
            as_index=False,
        )
        .size()
        .rename(columns={"size": "event_count"})
    )

    return result[
        ["location", "obs_date", "weather_category", "event_count"]
    ]


def build_utah_daily_kpis(s):
    """Calculate statewide daily weather KPIs across all monitored cities."""
    data = s.copy()

    data["temperature_2m"] = pd.to_numeric(
        data["temperature_2m"],
        errors="coerce",
    )

    data["precipitation"] = pd.to_numeric(
        data["precipitation"],
        errors="coerce",
    )

    # Calculate each city's total precipitation for each local date.
    city_precipitation = (
        data.groupby(
            ["obs_date", "location"],
            as_index=False,
        )["precipitation"]
        .sum(min_count=1)
    )

    # Average the city-level daily totals to create a statewide average.
    daily_precipitation = (
        city_precipitation.groupby("obs_date")["precipitation"]
        .mean()
    )

    daily = data.groupby("obs_date").agg(
        avg_temperature_f=("temperature_2m", "mean"),
        freezing_city_hours=(
            "temperature_2m",
            lambda values: (values < config.FREEZING_F).sum(),
        ),
        cities_monitored=("location", "nunique"),
    )

    daily["avg_daily_precipitation_in"] = daily_precipitation

    return daily.reset_index()[
        [
            "obs_date",
            "avg_temperature_f",
            "freezing_city_hours",
            "cities_monitored",
            "avg_daily_precipitation_in",
        ]
    ]


# ---------- weather category ----------

def add_weather_category(s):
    """Translate Open-Meteo weather codes into readable dashboard categories."""
    result = s.copy()

    result["weather_category"] = (
        result["weather_code"]
        .map(config.WEATHER_CODE_CATEGORIES)
        .fillna("Unknown")
    )

    return result


# ---------- Gold writing ----------

BUILDERS = {
    "city_hourly_temperature": build_city_hourly_temperature,
    "weather_event_counts": build_weather_event_counts,
    "utah_daily_kpis": build_utah_daily_kpis,
}


def write_day(fs, day, s):
    """Build and overwrite each Gold table's Parquet partition for one date."""
    for table in config.GOLD_TABLES:
        df = BUILDERS[table](s)

        path = (
            f"{table}/"
            f"obs_date={day}/"
            "part-0.parquet"
        )

        utils.write_parquet(
            config.GOLD_CONTAINER,
            path,
            df,
        )

        log.info("Wrote %d rows to %s", len(df), path)


def export_csvs(fs):
    """Export one CSV per table using only the dates being rebuilt."""
    days = days_to_rebuild()

    for table in config.GOLD_TABLES:
        frames = []

        paths = utils.list_paths(
            config.GOLD_CONTAINER,
            table,
            recursive=True,
        )

        for path, is_directory in paths:
            if is_directory or not path.endswith(".parquet"):
                continue

            # Ignore partitions outside the three rebuild dates.
            if not any(f"obs_date={day}/" in path for day in days):
                continue

            df = utils.read_parquet(
                config.GOLD_CONTAINER,
                path,
            )

            if df is not None and not df.empty:
                frames.append(df)

        full = (
            pd.concat(frames, ignore_index=True)
            if frames
            else pd.DataFrame()
        )

        csv_path = (
            f"{config.GOLD_TABLEAU_DIR}/"
            f"{table}.csv"
        )

        utils.write_csv(
            config.GOLD_CONTAINER,
            csv_path,
            full,
        )

        log.info("Exported %d rows to %s", len(full), csv_path)
