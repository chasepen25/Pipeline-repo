# Utah Weather Medallion Pipeline

DATA 5330/6330 final project. Every 2 hours this pipeline pulls hourly weather for 8 Utah cities from the
[Open-Meteo](https://open-meteo.com/en/docs) API, stores it in Azure Data Lake (ADLS Gen2) as Bronze, Silver
and Gold layers, and ends in small tables a dashboard reads.

Cities: Salt Lake City, Ogden, Logan, Provo, Park City, Tremonton, St. George, Moab.

## How it works

| Layer | Reads | Writes | Partition folders |
| --- | --- | --- | --- |
| Bronze | Open-Meteo API | Raw responses as `.jsonl`, one file per run | `load_date=` / `load_hr=` (UTC run time) |
| Silver | New Bronze files | One clean row per city per hour, as Parquet | `obs_date=` / `obs_hr=` (Mountain time) |
| Gold | Last 3 days of Silver | 3 Tableau tables as Parquet, plus one CSV each in `gold/tableau/` | `obs_date=` (Mountain time) |

- **Bronze** asks the API for every hour since its last successful run (`start_hour` / `end_hour`), so a missed
  run is filled in by the next one. It only adds new files and never changes old ones.
- **Silver** flattens the API's lists into rows, fixes data types, keeps the newest copy of each city and hour,
  and adds columns such as `weather_category`, `is_freezing` and `icy_risk`.
- **Gold** rebuilds the last 3 days every run into `city_daily_summary`, `utah_hourly_summary` and
  `city_weather_events`.
- Watermark files live in the `meta` container: `openmeteo_to_bronze.json` and `bronze_to_silver.json`.
  Each one moves forward only after that layer's write succeeds.

## Tableau data and stakeholder

**Stakeholder:** A Utah county road-maintenance planner prioritizing winter-weather monitoring.

The Gold tables support these questions:

1. Which cities and hours show snow, rain, fog, thunderstorms, or potential icy conditions?
2. How do Utah-wide temperature, precipitation, and wind conditions change by hour?
3. Which cities have the most freezing-risk hours and snowfall or rainfall by day?

Connect Tableau to the flat CSVs in the Gold container's `tableau/` folder:

- `utah_hourly_summary.csv` includes both `time_local` (Mountain wall-clock time for charts) and `time_utc`.
- `city_daily_summary.csv` has one city-day row with temperature, precipitation, wind, freezing-hour, and icy-risk summaries.
- `city_weather_events.csv` has notable city-hour weather conditions; cold temperature by itself is not an event.

The source is Open-Meteo weather-model output, not measurements from local weather stations. Add that note visibly in Tableau. The icy-risk field is a simple model-based indicator, not a road-surface measurement or safety advisory.

## Files

All code is in `pipeline/`.

| File | What it does |
| --- | --- |
| `config.py` | Every setting: API, cities, weather fields, folder and table names |
| `utils.py` | Shared helpers: logging, lake connection, watermarks, reading and writing files |
| `bronze.py`, `silver.py`, `gold.py` | Entry points; each one lists its steps in order |
| `bronze_utils.py`, `silver_utils.py`, `gold_utils.py` | The work for each layer |
| `requirements.txt` | Python packages |
| `.env.example` | Template for the storage account name and key |

## Run it on a laptop

From the `pipeline/` folder:

```
python -m pip install -r requirements.txt
cp .env.example .env
```

Fill in `AZURE_STORAGE_ACCOUNT_NAME` and `AZURE_STORAGE_ACCOUNT_KEY` in `.env`, then run the layers in order:

```
python bronze.py
python silver.py
python gold.py
```

Each script prints `PIPELINE_OK` when it finishes. Run `bronze.py` again a minute later and it returns far fewer
rows, because it starts from the watermark.

The storage account needs four containers: `bronze`, `silver`, `gold` and `meta`.

## Secrets

`.env` holds the storage key and is listed in `.gitignore`, so it never goes to GitHub. On the Airflow VM the
DAG passes the account name and key in as environment variables; `config.py` accepts either naming style.

## Orchestration

Three Airflow DAGs run the layers on short-lived Azure VMs: `medallion_bronze` runs every 2 hours and triggers
`medallion_silver`, which triggers `medallion_gold`. DAGs repo:
[Ahnaf022/data-5330-final-airflow-proj](https://github.com/Ahnaf022/data-5330-final-airflow-proj)

## Team

Ahnaf Islam, Chase Penrose, Landon Russell
