"""
UrbanHub - IoT Pollution Module
Configuration centralisée chargée depuis le fichier .env
"""

import os
from pathlib import Path
from dotenv import load_dotenv

# Charger le .env du module iot_pollution
ENV_PATH = Path(__file__).parent / ".env"
load_dotenv(ENV_PATH)


class Config:
    """Configuration du module IoT Pollution."""

    # --- S3 ---
    S3_ENDPOINT_URL: str = os.getenv("IPSSI_S3_ENDPOINT", "")
    S3_ACCESS_KEY: str = os.getenv("IPSSI_S3_ACCESS_KEY", "")
    S3_SECRET_KEY: str = os.getenv("IPSSI_S3_SECRET_KEY", "")
    S3_BUCKET: str = os.getenv("IPSSI_S3_BUCKET", "urbanhub-datalake")
    S3_REGION: str = os.getenv("IPSSI_S3_REGION", "fr-par")

    # --- OpenAQ API ---
    OPENAQ_API_URL: str = os.getenv("OPENAQ_API_URL", "https://api.openaq.org/v3")
    OPENAQ_API_KEY: str = os.getenv("OPENAQ_API_KEY", "")

    # --- Villes cibles ---
    TARGET_CITIES: list = [
        c.strip()
        for c in os.getenv(
            "TARGET_CITIES",
            "Paris,Marseille,Lyon,Nice,Strasbourg,Lille,Rennes,Bordeaux",
        ).split(",")
    ]

    # --- Polluants cibles ---
    TARGET_POLLUTANTS: list = [
        p.strip()
        for p in os.getenv("TARGET_POLLUTANTS", "pm25,o3,pm10,co,no2").split(",")
    ]

    # --- Paramètres d'ingestion ---
    INGESTION_INTERVAL_MINUTES: int = int(os.getenv("INGESTION_INTERVAL_MINUTES", "15"))
    HISTORICAL_YEARS: int = int(os.getenv("HISTORICAL_YEARS", "2"))

    # --- Logging ---
    LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO")

    # --- Chemins ---
    BASE_DIR: Path = Path(__file__).parent

    @classmethod
    def display(cls):
        """Affiche la configuration (sans les secrets)."""
        print("=" * 60)
        print("UrbanHub - IoT Pollution Configuration")
        print("=" * 60)
        print(f"  S3 Endpoint : {cls.S3_ENDPOINT_URL}")
        print(f"  S3 Bucket   : {cls.S3_BUCKET}")
        print(f"  S3 Region   : {cls.S3_REGION}")
        print(f"  OpenAQ URL  : {cls.OPENAQ_API_URL}")
        print(f"  Cities      : {cls.TARGET_CITIES}")
        print(f"  Pollutants  : {cls.TARGET_POLLUTANTS}")
        print(f"  Interval    : {cls.INGESTION_INTERVAL_MINUTES} min")
        print(f"  History     : {cls.HISTORICAL_YEARS} years")
        print(f"  Log Level   : {cls.LOG_LEVEL}")
        print("=" * 60)
