import io
import json
import os
import sys
import datetime
import requests
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "common"))
from garage_storage import upload_file

STATIONS_FILE = "france_stations.csv"
BRONZE_LOCAL_DIR = "bronze/batch_weather"
BRONZE_S3_PREFIX = "bronze/batch_weather"
UPLOAD_TO_S3 = True
N_YEARS = 5
MAX_WORKERS = 16
REQUEST_TIMEOUT = 30
FAILURES_FILE = "download_failures.csv"

HTTPS_TEMPLATE = "https://www.ncei.noaa.gov/data/global-hourly/access/{year}/{station_id}.csv"

CURRENT_YEAR = datetime.date.today().year
YEARS = list(range(CURRENT_YEAR - N_YEARS, CURRENT_YEAR))


def download_and_upload(station_id: str, year: int) -> tuple[str, int, bool, str]:
    url = HTTPS_TEMPLATE.format(year=year, station_id=station_id)
    dest_dir = os.path.join(BRONZE_LOCAL_DIR, str(year))
    os.makedirs(dest_dir, exist_ok=True)
    dest_path = os.path.join(dest_dir, f"{station_id}.json")

    try:
        resp = requests.get(url, timeout=REQUEST_TIMEOUT)
    except Exception as e:
        return (station_id, year, False, f"erreur réseau NOAA : {e}")

    if resp.status_code != 200 or not resp.content:
        return (station_id, year, False, f"HTTP {resp.status_code}")

    try:
        raw_df = pd.read_csv(io.StringIO(resp.text), dtype=str)
        records = raw_df.to_dict(orient="records")
    except Exception as e:
        return (station_id, year, False, f"CSV NOAA reçu mais illisible : {e}")

    with open(dest_path, "w", encoding="utf-8") as f:
        json.dump(records, f, ensure_ascii=False)

    if UPLOAD_TO_S3:
        s3_key = f"{BRONZE_S3_PREFIX}/{year}/{station_id}.json"
        ok, err = upload_file(dest_path, s3_key)
        if not ok:
            return (station_id, year, False, f"téléchargé mais échec upload Garage : {err}")

    return (station_id, year, True, "")


def main():
    stations = pd.read_csv(STATIONS_FILE, dtype=str)
    station_ids = stations["station_id"].dropna().unique().tolist()
    tasks = [(sid, yr) for sid in station_ids for yr in YEARS]

    failed_list = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(download_and_upload, sid, yr): (sid, yr) for sid, yr in tasks}
        for future in as_completed(futures):
            station_id, year, ok, err = future.result()
            if not ok:
                failed_list.append((station_id, year, err))

    if failed_list:
        fail_df = pd.DataFrame(failed_list, columns=["station_id", "year", "error"])
        fail_df.to_csv(FAILURES_FILE, index=False)


if __name__ == "__main__":
    main()


def main():
    stations = pd.read_csv(STATIONS_FILE, dtype=str)
    station_ids = stations["station_id"].dropna().unique().tolist()
    tasks = [(sid, yr) for sid in station_ids for yr in YEARS]

    failed_list = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(download_and_upload, sid, yr): (sid, yr) for sid, yr in tasks}
        for future in as_completed(futures):
            station_id, year, ok, err = future.result()
            if not ok:
                failed_list.append((station_id, year, err))

    if failed_list:
        fail_df = pd.DataFrame(failed_list, columns=["station_id", "year", "error"])
        fail_df.to_csv(FAILURES_FILE, index=False)


if __name__ == "__main__":
    main()