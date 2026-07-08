import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))

import requests
from datetime import datetime
import pytz
from pathlib import Path
import json
from config import CITY_NETWORKS, API_BASE_URL, BRONZE_PREFIX
from common.garage_storage import get_s3_client, get_bucket


def fetch_city_data(city_name: str, network_id: str) -> dict:
    url = f"{API_BASE_URL}/{network_id}"
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        return {
            "city": city_name,
            "network_id": network_id,
            "data": data,
            "timestamp": datetime.now(pytz.UTC).isoformat(),
            "success": True,
            "error": None
        }
    except Exception as e:
        return {
            "city": city_name,
            "network_id": network_id,
            "data": None,
            "timestamp": datetime.now(pytz.UTC).isoformat(),
            "success": False,
            "error": str(e)
        }


def extract_stations_data(city_data: dict) -> list:
    if not city_data["success"] or not city_data["data"]:
        return []
    
    city_name = city_data["city"]
    network_data = city_data["data"]["network"]
    stations = network_data.get("stations", [])
    
    records = []
    for station in stations:
        record = {
            "city": city_name,
            "network_id": city_data["network_id"],
            "station_id": station.get("id"),
            "station_name": station.get("name"),
            "latitude": station.get("latitude"),
            "longitude": station.get("longitude"),
            "free_bikes": station.get("free_bikes"),
            "empty_slots": station.get("empty_slots"),
            "timestamp": station.get("timestamp"),
            "collection_timestamp": city_data["timestamp"],
            "extra_info": station.get("extra", {})
        }
        
        records.append(record)
    
    return records


def save_to_json_local(data: list, city_name: str, timestamp: datetime) -> str:
    local_dir = Path("data/bronze") / city_name / timestamp.strftime("%Y/%m/%d")
    local_dir.mkdir(parents=True, exist_ok=True)
    
    filename = f"bikes_{timestamp.strftime('%Y%m%d_%H%M%S')}.json"
    filepath = local_dir / filename
    
    with open(filepath, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    
    return str(filepath)


def upload_to_s3(local_path: str, city_name: str, timestamp: datetime) -> bool:
    s3_client = get_s3_client()
    bucket = get_bucket()
    
    s3_key = f"{BRONZE_PREFIX}/{city_name}/{timestamp.strftime('%Y/%m/%d')}/bikes_{timestamp.strftime('%Y%m%d_%H%M%S')}.json"
    
    try:
        s3_client.upload_file(local_path, bucket, s3_key)
        print(f"[OK] Uploaded {city_name} to s3://{bucket}/{s3_key}")
        return True
    except Exception as e:
        print(f"[ERROR] Failed to upload {city_name}: {e}")
        return False


def collect_all_cities():
    print(f"Starting bike data collection at {datetime.now(pytz.UTC).isoformat()}")
    
    timestamp = datetime.now(pytz.UTC)
    results = {"success": 0, "failed": 0}
    
    for city_name, network_id in CITY_NETWORKS.items():
        print(f"\nCollecting data for {city_name} ({network_id})...")
        
        city_data = fetch_city_data(city_name, network_id)
        
        if not city_data["success"]:
            print(f"[ERROR] Failed to fetch data: {city_data['error']}")
            results["failed"] += 1
            continue
        
        stations_data = extract_stations_data(city_data)
        
        if not stations_data:
            print(f"[ERROR] No stations data found")
            results["failed"] += 1
            continue
        
        print(f"  Found {len(stations_data)} stations")
        
        local_path = save_to_json_local(stations_data, city_name, timestamp)
        print(f"  Saved locally: {local_path}")
        
        if upload_to_s3(local_path, city_name, timestamp):
            results["success"] += 1
        else:
            results["failed"] += 1
    
    print(f"\n{'='*60}")
    print(f"Collection completed: {results['success']} successful, {results['failed']} failed")
    print(f"{'='*60}\n")
    
    return results


if __name__ == "__main__":
    collect_all_cities()
