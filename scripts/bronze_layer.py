import requests
import json
import time
from datetime import datetime
from pathlib import Path


URL = "https://opensky-network.org/api/states/all"
MAX_RETRIES = 3

def run_bronze_ingestion(**context):
    for attempt in range(MAX_RETRIES):
        response = requests.get(URL, timeout=30)
        if response.status_code == 429:
            wait = 2 ** attempt * 15  # 15s, 30s, 60s
            print(f"Rate limited (429). Retrying in {wait}s (attempt {attempt + 1}/{MAX_RETRIES})")
            time.sleep(wait)
            continue
        response.raise_for_status()
        break
    else:
        raise requests.exceptions.HTTPError("Still rate-limited after all retries")

    data = response.json()
    timestamp = datetime.utcnow().strftime("%Y%m%d%H%M%S")

    path = Path(f"/opt/airflow/data/bronze/flight_data_{timestamp}.json")
    path.parent.mkdir(parents=True, exist_ok=True)

    with open(path, "w") as f:
        json.dump(data, f)

    context['ti'].xcom_push(key='bronze_file', value=str(path))