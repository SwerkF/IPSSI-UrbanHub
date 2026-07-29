from collect_bikes_data import collect_all_cities, create_producer


def run_collection():
    print("\n" + "=" * 80)
    print("Running UrbanHub Bike Data Collection (Kafka producer, one-shot)")
    print("=" * 80 + "\n")

    print("Collecting raw data from CityBikes API and publishing to Kafka...")
    producer = create_producer()
    collect_results = collect_all_cities(producer)

    print("\n" + "=" * 80)
    print("Collection completed!")
    print(f"  Published: {collect_results['success']} cities collected successfully")
    print(f"  Failed: {collect_results['failed']} cities")
    print(f"  Records: {collect_results['records']}")
    print("=" * 80 + "\n")


if __name__ == "__main__":
    run_collection()
