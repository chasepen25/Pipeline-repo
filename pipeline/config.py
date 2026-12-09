"""Every setting for the Open-Meteo medallion pipeline, in one place.

Secrets (storage account name and key) come from environment variables, never from this file.
On a laptop they are read from .env; on the Airflow VM the DAG sets them for the run.
"""
import os

from dotenv import load_dotenv

load_dotenv()

### GENERIC
# Accept either naming style so the same code works with our .env and with the Airflow Variables.
STORAGE_ACCOUNT = os.getenv("AZURE_STORAGE_ACCOUNT_NAME") or os.getenv("STORAGE_ACCOUNT")
STORAGE_KEY = os.getenv("AZURE_STORAGE_ACCOUNT_KEY") or os.getenv("STORAGE_KEY")

BRONZE_CONTAINER = "bronze"
SILVER_CONTAINER = "silver"
GOLD_CONTAINER = "gold"
META_CONTAINER = "meta"

LOCAL_TZ = "America/Denver"

### BRONZE
API_URL = "https://api.open-meteo.com/v1/forecast"

# (name, latitude, longitude). Order matters: Open-Meteo returns results in the same order.
LOCATIONS = [
    ("Salt Lake City", 40.7608, -111.8910),
    ("Ogden", 41.2230, -111.9738),
    ("Logan", 41.7370, -111.8338),
    ("Provo", 40.2338, -111.6585),
    ("Park City", 40.6461, -111.4980),
    ("Tremonton", 41.7110, -112.1652),
    ("St. George", 37.0965, -113.5684),
    ("Moab", 38.5733, -109.5498),
]

HOURLY_VARS = [
    "temperature_2m",
    "relative_humidity_2m",
    "dew_point_2m",
    "apparent_temperature",
    "precipitation_probability",
    "precipitation",
    "rain",
    "snowfall",
    "weather_code",
    "pressure_msl",
    "surface_pressure",
    "cloud_cover",
    "visibility",
    "wind_speed_10m",
    "wind_direction_10m",
    "wind_gusts_10m",
]

API_UNITS = {
    "temperature_unit": "fahrenheit",
    "wind_speed_unit": "mph",
    "precipitation_unit": "inch",
}

FIRST_RUN_LOOKBACK_HOURS = 24  # only used when no watermark exists yet
API_TIMEOUT_SECONDS = 60

BRONZE_DIR = "openmeteo"
BRONZE_WATERMARK = "openmeteo_to_bronze.json"

### SILVER
SILVER_DIR = "weather_hourly"
SILVER_WATERMARK = "bronze_to_silver.json"
SILVER_KEY = ["location", "time_utc"]  # one row per location per hour

FREEZING_F = 32.0

# WMO weather codes used by Open-Meteo
WEATHER_CODE_LABELS = {
    0: "Clear sky", 1: "Mainly clear", 2: "Partly cloudy", 3: "Overcast",
    45: "Fog", 48: "Depositing rime fog",
    51: "Light drizzle", 53: "Moderate drizzle", 55: "Dense drizzle",
    56: "Light freezing drizzle", 57: "Dense freezing drizzle",
    61: "Slight rain", 63: "Moderate rain", 65: "Heavy rain",
    66: "Light freezing rain", 67: "Heavy freezing rain",
    71: "Slight snow", 73: "Moderate snow", 75: "Heavy snow", 77: "Snow grains",
    80: "Slight rain showers", 81: "Moderate rain showers", 82: "Violent rain showers",
    85: "Slight snow showers", 86: "Heavy snow showers",
    95: "Thunderstorm", 96: "Thunderstorm with slight hail", 99: "Thunderstorm with heavy hail",
}

WEATHER_CODE_CATEGORIES = {
    0: "Clear", 1: "Clear", 2: "Cloudy", 3: "Cloudy",
    45: "Fog", 48: "Fog",
    51: "Drizzle", 53: "Drizzle", 55: "Drizzle",
    56: "Freezing rain", 57: "Freezing rain", 66: "Freezing rain", 67: "Freezing rain",
    61: "Rain", 63: "Rain", 65: "Rain", 80: "Rain", 81: "Rain", 82: "Rain",
    71: "Snow", 73: "Snow", 75: "Snow", 77: "Snow", 85: "Snow", 86: "Snow",
    95: "Thunderstorm", 96: "Thunderstorm", 99: "Thunderstorm",
}

### GOLD

### GOLD

GOLD_REBUILD_DAYS = 3

GOLD_TABLES = [
    "city_daily_summary",
    "utah_hourly_summary",
    "city_weather_events",
]

GOLD_TABLEAU_DIR = "tableau"