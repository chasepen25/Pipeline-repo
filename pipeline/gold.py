
"""
gold.py
Layer 3 of 3: Silver -> Gold.

Rebuild recent weather dashboard tables from Silver data.
"""

import config
import utils
import gold_utils

log = utils.get_logger("gold")


def main():
    # 1. Connect to the data lake.
    fs = utils.get_lake()

    # 2. Determine which local dates need rebuilding.
    days = gold_utils.days_to_rebuild()

    # 3. Read the Silver partitions for those dates.
    silver = gold_utils.read_silver(fs, days)

    if silver.empty:
        log.info("No Silver data for the rebuild dates. Gold done.")
        return

    # 4. Add readable weather categories from Open-Meteo codes.
    silver = gold_utils.add_weather_category(silver)

    # 5. Rebuild each date's Gold Parquet partitions.
    for day in days:
        daily = silver[silver["obs_date"] == day].copy()

        if daily.empty:
            log.info("No Silver rows for %s. Skipping.", day)
            continue

        gold_utils.write_day(fs, day, daily)

    # 6. Export one flat CSV per Gold table for Tableau.
    gold_utils.export_csvs(fs)

    log.info("Gold completed successfully.")


if __name__ == "__main__":
    utils.run(main, log)
