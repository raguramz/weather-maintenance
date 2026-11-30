import json
import requests
from datetime import datetime, timezone

url = "https://api.open-meteo.com/v1/forecast"
params = {
    "latitude": "54.0",
    "longitude": "-128.7",
    "hourly": ",".join([
        "temperature_2m", "relative_humidity_2m",
        "precipitation_probability", "precipitation",
        "weather_code", "visibility",
        "wind_speed_10m", "wind_gusts_10m"
    ]),
    "forecast_days": 7,
    "timezone": "America/Vancouver"
}
response = requests.get(url, params=params, timeout=30)
response.raise_for_status()
payload = response.json()
extracted_at = datetime.now(timezone.utc)
payload["extracted_at_utc"] = extracted_at.isoformat()
file_name = extracted_at.strftime("weather_%Y%m%d_%H%M%S.json")
output_path = f"/Volumes/raguram_learning/maintenance_weather/raw_api/weather/{file_name}"
dbutils.fs.put(output_path, json.dumps(payload), overwrite=True)
