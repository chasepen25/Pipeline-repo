"""Silver entry point: the step list only. The work happens in silver_utils.py."""
import pandas as pd

from config import SILVER_WATERMARK
from silver_utils import clean, flatten, read_new_bronze, write_silver
from utils import get_logger, run, write_watermark

log = get_logger("silver")


def main():
    lines = read_new_bronze(log)                        # 1. new Bronze lines since the watermark
    if not lines:
        log.info("No new Bronze lines; nothing to do")
        return
    df = clean(flatten(lines))                          # 2. reshape, type, dedupe, derive
    write_silver(df, log)                               # 3. overwrite touched hour partitions
    new_wm = max(pd.Timestamp(line["load_ts"]) for line in lines).to_pydatetime()
    write_watermark(SILVER_WATERMARK, new_wm)           # 4. only now move the watermark forward
    log.info("Watermark moved to %s", new_wm.isoformat())


if __name__ == "__main__":
    run(main, log)
