from datetime import timedelta

import config
import utils
import bronze_utils

end = utils.now_utc()
start = end - timedelta(hours=2)

city = config.CITIES["Logan"]

print("Testing Open-Meteo API...")
print("Start:", start)
print("End:", end)

weather = bronze_utils.fetch_weather(start, end, city)

print("\nHourly timestamps returned:")
for timestamp in weather["hourly"]["time"]:
    print(timestamp)

print("\nNumber of hourly records:", len(weather["hourly"]["time"]))