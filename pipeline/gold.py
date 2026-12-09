"""
gold.py
Entry point for the Gold weather layer.

Rebuilds the most recent GOLD_REBUILD_DAYS of weather data from Silver,
overwrites the corresponding daily Gold partitions, and exports CSVs
for Tableau.
"""

import utils
import gold_utils

log = utils.get_logger("gold")


def main():

    days = gold_utils.days_to_rebuild()                # 1. which days to rebuild
    silver = gold_utils.read_silver(days)         # 2. read those days from Silver
    if silver.empty:
        log.info("No Silver data for these days. Gold done.")
        return

    for day, s in silver.groupby("obs_date"):        # 3. build + overwrite each day
        gold_utils.write_day(day, s)

    gold_utils.export_csvs()                      # 4. flat CSVs for Tableau
    log.info("Gold done.")


if __name__ == "__main__":
    utils.run(main, log)