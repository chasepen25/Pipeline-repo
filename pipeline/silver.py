
"""
silver.py
Layer 2 of 3: Bronze -> Silver.

Flatten and clean hourly Open-Meteo weather data.
Write standardized Parquet files partitioned by observation date and hour.
"""

import config
import utils
import silver_utils

log = utils.get_logger("silver")


def main():
    # 1. Determine the UTC processing window.
    start_hour, end_hour = silver_utils.get_processing_window()

    log.info(
        "Processing weather data from %s through %s",
        start_hour,
        end_hour,
    )

    # 2. Read Bronze records for the processing window.
    raw = silver_utils.read_bronze_window(
        start_hour,
        end_hour,
    )

    if raw.empty:
        log.info("No Bronze weather data found. Silver done.")
        return

    # 3. Flatten nested hourly JSON into individual rows.
    df = silver_utils.flatten(raw)

    if df.empty:
        log.info("No hourly weather records found. Silver done.")
        return

    # 4. Clean and standardize the weather records.
    df = silver_utils.clean(
        df,
        start_hour,
        end_hour,
    )

    if df.empty:
        log.info("No valid weather records remain. Silver done.")
        return

    # 5. Remove duplicate location/hour records.
    df = silver_utils.dedupe(df)

    log.info("Prepared %d hourly weather records", len(df))

    # 6. Write partitioned Silver Parquet files.
    silver_utils.write_partitions(df)

    # 7. Advance watermark only after successful writes.
    utils.write_watermark(
        config.SILVER_WATERMARK,
        end_hour,
    )

    log.info(
        "Silver completed. Watermark moved to %s.",
        end_hour,
    )


if __name__ == "__main__":
    utils.run(main, log)
