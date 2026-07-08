import math
import datetime
import pandas as pd

LEGACY_URL = "https://www.ncei.noaa.gov/pub/data/noaa/isd-history.csv"
OUTPUT_PATH = "france_stations.csv"

RADIUS_KM = 40
N_YEARS_REQUIRED = 5

CITY_COORDS = {
    "Paris": (48.8566, 2.3522),
    "Marseille": (43.2965, 5.3698),
    "Lyon": (45.7640, 4.8357),
    "Strasbourg": (48.5734, 7.7521),
    "Lille": (50.6292, 3.0573),
    "Rennes": (48.1173, -1.6778),
    "Bordeaux": (44.8378, -0.5792),
}


def haversine_km(lat1, lon1, lat2, lon2) -> float:
    R = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlambda / 2) ** 2
    return 2 * R * math.asin(math.sqrt(a))


def load_station_history(url: str = LEGACY_URL) -> pd.DataFrame:
    return pd.read_csv(url, dtype=str)


def filter_france_active(df: pd.DataFrame) -> pd.DataFrame:
    required_cols = ("CTRY", "USAF", "WBAN", "LAT", "LON", "BEGIN", "END")
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        raise KeyError(f"Colonnes absentes : {missing}. Colonnes disponibles : {list(df.columns)}")

    france = df[df["CTRY"] == "FR"].copy()
    france["station_id"] = france["USAF"].str.strip() + france["WBAN"].str.strip()
    france["LAT"] = pd.to_numeric(france["LAT"], errors="coerce")
    france["LON"] = pd.to_numeric(france["LON"], errors="coerce")
    france = france.dropna(subset=["LAT", "LON"])

    france["begin_year"] = pd.to_numeric(france["BEGIN"].str[:4], errors="coerce")
    france["end_year"] = pd.to_numeric(france["END"].str[:4], errors="coerce")

    current_year = datetime.date.today().year
    cutoff_begin = current_year - N_YEARS_REQUIRED
    active = france[
        (france["begin_year"] <= cutoff_begin) &
        (france["end_year"] >= current_year - 1)
    ].copy()

    return active


def find_candidates(stations: pd.DataFrame, city: str, lat: float, lon: float) -> pd.DataFrame:
    stations = stations.copy()
    stations["distance_km"] = stations.apply(
        lambda r: haversine_km(lat, lon, r["LAT"], r["LON"]), axis=1
    )
    candidates = stations[stations["distance_km"] <= RADIUS_KM].sort_values("distance_km")
    candidates["city"] = city
    return candidates


def main():
    df = load_station_history()
    active_france = filter_france_active(df)

    selected_rows = []
    missing_cities = []

    for city, (lat, lon) in CITY_COORDS.items():
        cands = find_candidates(active_france, city, lat, lon)
        if cands.empty:
            missing_cities.append(city)
            continue
        selected_rows.append(cands.iloc[0])

    if missing_cities:
        raise RuntimeError(
            f"Aucune station trouvée pour : {missing_cities}. "
        )

    selected_df = pd.DataFrame(selected_rows)
    selected_df.to_csv(OUTPUT_PATH, index=False)


if __name__ == "__main__":
    main()