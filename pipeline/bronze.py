"""Bronze entry point: the step list only. The work happens in bronze_utils.py."""
from bronze_utils import call_api, get_window, write_bronze
from config import BRONZE_WATERMARK
from utils import get_logger, run, utc_now, write_watermark

log = get_logger("bronze")


def main():
    load_time = utc_now()
    start, end = get_window(log)                        # 1. where did the last successful run stop?
    records = call_api(start, end, load_time, log)      # 2. ask the API for everything since then
    write_bronze(records, load_time, log)               # 3. append the raw file to the lake
    write_watermark(BRONZE_WATERMARK, end)              # 4. only now move the watermark forward
    log.info("Watermark moved to %s", end.isoformat())


if __name__ == "__main__":
    run(main, log)
