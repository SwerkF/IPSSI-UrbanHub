import sys
from datetime import datetime
import pytz
from collect_bikes_data import collect_all_cities


def run_collection():
    print("\n" + "=" * 80)
    print("Running UrbanHub Bike Data Collection (Bronze Layer)")
    print("=" * 80 + "\n")
    
    print("Collecting raw data from CityBikes API...")
    collect_results = collect_all_cities()
    
    print("\n" + "=" * 80)
    print("Collection completed!")
    print(f"  Bronze: {collect_results['success']} cities collected successfully")
    print(f"  Failed: {collect_results['failed']} cities")
    print("=" * 80 + "\n")


if __name__ == "__main__":
    run_collection()
