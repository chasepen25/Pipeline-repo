"""
bronze.py  (Layer 1 of 3)

Pull hourly weather data from Open-Meteo for 10 Utah cities.
Save each raw API response as one JSON record per line,
partitioned by the time we loaded it.
"""

import config
import utils
import bronze_utils

log = utils.get_logger("bronze")


def main():
    fs = utils.get_fs()

    start = bronze_utils.get_start_time(fs)          # 1. where did the last run stop?
    run_ts = utils.now_utc()                          # 2. where will this run stop?
    for city_name, city in config.CITIES.items():
        log.info("Fetching weather for %s", city_name)
        weather = bronze_utils.fetch_weather(start, run_ts, city)
        bronze_utils.write_weather(fs, weather, run_ts, city_name)    # 4. write this run's partition
    utils.write_watermark(fs, config.BRONZE_WATERMARK, run_ts)   # 5. only after step 4 worked

    log.info("Watermark moved to %s. Bronze done.", run_ts)


if __name__ == "__main__":
    utils.run(main, "bronze")
