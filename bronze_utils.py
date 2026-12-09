"""
bronze_utils.py
Functions used only by the Bronze layer.
"""

from datetime import timedelta

import requests

import config
import utils

log = utils.get_logger("bronze")


def get_start_time(fs):
    """Where the last successful run stopped. On the very first run there is
    no watermark, so look back a few hours instead."""
    start = utils.read_watermark(fs, config.BRONZE_WATERMARK)
    if start is None:
        start = utils.now_utc() - timedelta(hours=config.FIRST_RUN_LOOKBACK_HOURS)
        log.info("First run, no watermark. Looking back %d hours.", config.FIRST_RUN_LOOKBACK_HOURS)
    log.info("Start time: %s", start)
    return start


def fetch_weather(start, end, city):
    """Request hourly weather data from Open-Meteo for each configured city."""
    params = {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "hourly": ",".join(config.HOURLY_VARIABLES),
        "start_hour": start.strftime("%Y-%m-%dT%H:00"),
        "end_hour": end.strftime("%Y-%m-%dT%H:00"),
        "timezone": config.TIMEZONE,
    }

    response = requests.get(config.OPEN_METEO_URL, params=params, timeout=60)
    response.raise_for_status()

    weather = response.json()
    hour_count = len(weather["hourly"]["time"])
    log.info("Open-Meteo returned %d hourly records", hour_count)
    return weather


def write_weather(fs, weather, run_ts, city_name):
    """Write the raw weather response with a load timestamp into this run's Bronze partition."""
    weather["city"] = city_name
    weather["load_ts"] = utils.to_text(run_ts)
    path = (f"{config.BRONZE_PATH}/load_date={run_ts:%Y-%m-%d}/load_hr={run_ts:%H}"
            f"/weather_{city_name.replace(' ', '_')}_{run_ts:%H%M%S}.jsonl")
    utils.write_jsonl(fs, path, [weather])
    log.info("Wrote 1 weather record to %s", path)
