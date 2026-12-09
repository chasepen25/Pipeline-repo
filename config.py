"""
config.py
Every setting in one place. Secrets come from environment variables
(copy .env.example to pipeline/.env on your laptop; the DAG sets them on the VM).
"""


import os
from dotenv import load_dotenv

load_dotenv()

### GENERIC CONFIG ###########################################################

# Azure storage account with hierarchical namespace ON, and one of its access keys
STORAGE_ACCOUNT = os.environ["STORAGE_ACCOUNT"]
STORAGE_KEY = os.environ["STORAGE_KEY"]

# Where watermark files live. Format for every path is "container/folder".
WATERMARK_PATH = "meta/watermarks"

# One timestamp format for the whole pipeline, always UTC: 2026-11-01T13:00:08Z
TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


### BRONZE CONFIG ############################################################


# Open-Meteo API endpoint
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"

# 10 Utah cities and their coordinates
CITIES = {
    "Logan": {"latitude": 41.7370, "longitude": -111.8338},
    "Ogden": {"latitude": 41.2230, "longitude": -111.9738},
    "Salt Lake City": {"latitude": 40.7608, "longitude": -111.8910},
    "Park City": {"latitude": 40.6461, "longitude": -111.4980},
    "Provo": {"latitude": 40.2338, "longitude": -111.6585},
    "Price": {"latitude": 39.5994, "longitude": -110.8107},
    "Vernal": {"latitude": 40.4555, "longitude": -109.5287},
    "Richfield": {"latitude": 38.7725, "longitude": -112.0841},
    "Moab": {"latitude": 38.5733, "longitude": -109.5498},
    "St. George": {"latitude": 37.0965, "longitude": -113.5684},
}

# Weather measurements requested from the API
HOURLY_VARIABLES = [
    "temperature_2m",
    "apparent_temperature",
    "relative_humidity_2m",
    "dew_point_2m",
    "precipitation",
    "precipitation_probability",
    "rain",
    "showers",
    "snowfall",
    "snow_depth",
    "weather_code",
    "cloud_cover",
    "cloud_cover_low",
    "cloud_cover_mid",
    "cloud_cover_high",
    "wind_speed_10m",
    "wind_direction_10m",
    "wind_gusts_10m",
    "visibility",
    "uv_index",
]

TIMEZONE = "UTC"

BRONZE_PATH = "bronze/weather"
BRONZE_WATERMARK = "open_meteo_to_bronze"

FIRST_RUN_LOOKBACK_HOURS = 2        # no watermark yet? look back this far


### SILVER CONFIG ############################################################

SILVER_PATH = "silver/weather"
SILVER_WATERMARK = "bronze_to_silver"


### GOLD CONFIG ##############################################################

GOLD_PATH = "gold"
GOLD_TABLES = [
    "weather_summary",
    "city_comparison",
    "daily_summary",
]
GOLD_REBUILD_DAYS = 3               # Gold rebuilds the last N days every run
