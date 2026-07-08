"""
UrbanHub - IoT Pollution Module
Couche BRONZE : Collecte des données brutes depuis l'API OpenAQ.

Collecte les données de pollution pour les principales villes de France.
Stockage brut (tel quel) dans le Data Lake S3 au format JSON.

API OpenAQ v3 : https://docs.openaq.org/
"""

import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Optional

import pandas as pd
import requests
from loguru import logger

# --- Setup path ---
sys.path.insert(0, str(Path(__file__).parent.parent))
from config import Config
from utils.s3_manager import get_s3_manager

# --- Logger ---
logger.remove()
logger.add(sys.stderr, level=Config.LOG_LEVEL)

# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------
SOURCE_NAME = "openaq"
MAX_LOCATIONS_PER_CITY = 30 
POLLUTANTS_MAP = {
    "pm25": "pm2.5",
    "o3": "o3",
    "pm10": "pm10",
    "co": "co",
    "no2": "no2",
}

REQUIRED_COLUMNS = [
    "sensor_id",
    "longitude",
    "unit",
    "pollutant",
    "timestamp",
    "latitude",
    "value",
    "city",
    "location_name",
]


class OpenAQCollector:
    """
    Collecteur de données OpenAQ pour la couche Bronze.
    Récupère les mesures de pollution et les stocke brutes dans S3.
    """

    _rate_limit_cooldown = 0  # variable de classe pour le cooldown global

    def __init__(self):
        self.api_url = Config.OPENAQ_API_URL.rstrip("/")
        self.headers = {}
        if Config.OPENAQ_API_KEY:
            self.headers["X-API-Key"] = Config.OPENAQ_API_KEY

        self.s3 = get_s3_manager()
        self.cities = Config.TARGET_CITIES
        self.pollutants = Config.TARGET_POLLUTANTS

    # ------------------------------------------------------------------
    # Méthodes API
    # ------------------------------------------------------------------

    def _get(
        self, endpoint: str, params: Optional[dict] = None, retries: int = 5
    ) -> dict:
        """GET request vers l'API OpenAQ avec retry et backoff."""
        url = f"{self.api_url}/{endpoint.lstrip('/')}"

        for attempt in range(retries):
            try:
                resp = requests.get(url, headers=self.headers, params=params, timeout=30)

                if resp.status_code == 422:
                    return {}  # paramètre non supporté (normal)

                if resp.status_code == 429:
                    # Rate limit → backoff exponentiel
                    wait = min(5 * (2 ** attempt), 120)
                    logger.warning(f"Rate limited, retry {attempt+1}/{retries} dans {wait}s")
                    time.sleep(wait)
                    continue

                if resp.status_code >= 500:
                    raise requests.exceptions.RequestException(f"Server error {resp.status_code}")

                resp.raise_for_status()
                return resp.json()

            except requests.exceptions.RequestException as e:
                if attempt < retries - 1:
                    wait = min(2 ** attempt, 30)
                    logger.warning(f"Retry {attempt+1}/{retries} dans {wait}s pour {url}")
                    time.sleep(wait)
                else:
                    logger.error(f"Erreur API {url}: {e}")
                    return {}
        return {}

    # ------------------------------------------------------------------
    # Récupération des locations (sensors)
    # ------------------------------------------------------------------

    def fetch_locations(self, city: str) -> list[dict]:
        """
        Récupère les stations/locations OpenAQ pour une ville.
        Endpoint: GET /v3/locations
        """
        logger.info(f"Récupération des stations pour {city}...")
        all_locations = []
        page = 1
        limit = 100

        while True:
            params = {
                "country": "FR",
                "city": city,
                "limit": limit,
                "page": page,
            }
            data = self._get("locations", params)
            results = data.get("results", [])
            if not results:
                break

            all_locations.extend(results)
            logger.debug(f"  Page {page}: {len(results)} stations")

            # Arrêter si moins que le limit ou max atteint
            if len(results) < limit:
                break
            if len(all_locations) >= MAX_LOCATIONS_PER_CITY:
                break

            page += 1
            time.sleep(0.5)  # rate limiting

        logger.info(f"  → {len(all_locations)} stations trouvées pour {city} (limité à {MAX_LOCATIONS_PER_CITY})")
        return all_locations[:MAX_LOCATIONS_PER_CITY]

    # ------------------------------------------------------------------
    # Récupération des mesures (par sensor — seul endpoint qui fonctionne)
    # ------------------------------------------------------------------

    def fetch_measurements(
        self,
        sensor_id: int,
        date_from: datetime,
        date_to: datetime,
    ) -> list[dict]:
        """
        Récupère TOUTES les mesures pour un sensor (tous polluants).
        Endpoint: GET /v3/sensors/{sensor_id}/measurements
        """
        params = {
            "datetime_from": date_from.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "datetime_to": date_to.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "limit": 1000,
        }

        data = self._get(f"sensors/{sensor_id}/measurements", params)
        return data.get("results", [])

    # ------------------------------------------------------------------
    # Collecte complète
    # ------------------------------------------------------------------

    def collect_all(
        self,
        date_from: Optional[datetime] = None,
        date_to: Optional[datetime] = None,
    ) -> pd.DataFrame:
        """
        Collecte toutes les données par année et ville.
        Stocke 1 JSON par année et par ville.
        """
        if date_to is None:
            date_to = datetime.now(timezone.utc)
        if date_from is None:
            date_from = datetime(2021, 1, 1, tzinfo=timezone.utc)

        all_rows = []

        # Itérer année par année
        current_year = date_from.year
        end_year = date_to.year

        for year in range(current_year, end_year + 1):
            year_start = datetime(year, 1, 1, tzinfo=timezone.utc)
            year_end = min(datetime(year + 1, 1, 1, tzinfo=timezone.utc), date_to)

            logger.info(f"===== Année {year} =====")

            for city in self.cities:
                logger.info(f"--- {city} ({year}) ---")
                city_rows = []

                # Étape 1 : récupérer les stations
                locations = self.fetch_locations(city)

                if not locations:
                    logger.warning(f"Aucune station trouvée pour {city}")
                    continue

                # Étape 2 : 1 appel API par sensor
                for loc in locations:
                    loc_name = loc.get("name", "unknown")
                    lon = loc.get("coordinates", {}).get("longitude")
                    lat = loc.get("coordinates", {}).get("latitude")
                    sensors = loc.get("sensors", [])

                    for sensor in sensors:
                        sensor_id = sensor.get("id")
                        sensor_param = sensor.get("parameter", {}).get("name", "").lower()

                        matched = None
                        for p in self.pollutants:
                            if POLLUTANTS_MAP.get(p) == sensor_param:
                                matched = p
                                break
                        if matched is None:
                            continue

                        measurements = self.fetch_measurements(
                            sensor_id=sensor_id,
                            date_from=year_start,
                            date_to=year_end,
                        )

                        target_params = set(POLLUTANTS_MAP.values())
                        for m in measurements:
                            m_param = m.get("parameter", {}).get("name", "").lower() if isinstance(m.get("parameter"), dict) else ""
                            if m_param not in target_params:
                                continue

                            internal_p = None
                            for p, api_p in POLLUTANTS_MAP.items():
                                if api_p == m_param:
                                    internal_p = p
                                    break
                            if internal_p is None:
                                continue

                            row = {
                                "sensor_id": str(m.get("sensorsId", sensor_id)),
                                "longitude": lon,
                                "latitude": lat,
                                "unit": m.get("unit", ""),
                                "pollutant": internal_p,
                                "timestamp": m.get("period", {}).get("datetimeFrom", {}).get("utc"),
                                "value": m.get("value"),
                                "city": city,
                                "location_name": loc_name,
                            }
                            all_rows.append(row)
                            city_rows.append(row)

                        time.sleep(1.5)

                # Sauvegarder cette ville/année immédiatement
                if city_rows:
                    city_df = pd.DataFrame(city_rows, columns=REQUIRED_COLUMNS)
                    # Stocker avec année dans le chemin : bronze/iot_pollution/2021/paris/...
                    self.store_bronze(city_df, city=f"{year}/{city.lower().replace(' ', '_')}")
                    logger.info(f"  → {year}/{city}: {len(city_rows)} mesures sauvegardées")

                time.sleep(3)  # pause entre villes

            logger.info(f"===== Année {year} terminée =====")

        df = pd.DataFrame(all_rows, columns=REQUIRED_COLUMNS)
        logger.info(f"Collecte terminée : {len(df)} mesures au total ({len(all_rows)} lignes brutes)")
        if df.empty:
            logger.warning("⚠ Aucune mesure collectée ! Vérifiez l'API OpenAQ.")
        return df

    # ------------------------------------------------------------------
    # Stockage Bronze
    # ------------------------------------------------------------------

    def store_bronze(self, df: pd.DataFrame, city: str = ""):
        """Stocke les données brutes dans la couche Bronze du Data Lake (JSON)."""
        if df.empty:
            logger.warning("Aucune donnée à stocker en Bronze.")
            return

        timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        city_slug = city.lower().replace(" ", "_") if city else ""
        key = self.s3.write_json(
            df=df,
            layer="bronze",
            source=SOURCE_NAME,
            filename=f"pollution_raw_{timestamp}",
            city=city_slug,
        )
        logger.success(f"Bronze stocké → s3://{Config.S3_BUCKET}/{key}")

    # ------------------------------------------------------------------
    # Exécution
    # ------------------------------------------------------------------

    def run(self):
        """Exécute la collecte complète (2021-2026) et stocke par année/ville."""
        logger.info("=" * 60)
        logger.info("Démarrage collecte OpenAQ → Bronze (2021-2026)")
        logger.info("=" * 60)

        df = self.collect_all()
        # Les données sont déjà sauvegardées par collect_all()

        if df.empty:
            logger.warning("⚠ Aucune mesure collectée.")
        else:
            logger.success(f"Total : {len(df)} mesures sur {df['city'].nunique()} villes, {df['timestamp'].dt.year.nunique()} années")

        logger.info("=" * 60)
        logger.info("Collecte Bronze terminée.")
        logger.info("=" * 60)
        return df


# ------------------------------------------------------------------
# Point d'entrée
# ------------------------------------------------------------------
if __name__ == "__main__":
    collector = OpenAQCollector()
    collector.run()
