"""
UrbanHub - IoT Pollution Module
Orchestrateur CRON : Planification de l'ingestion périodique.

Simule un flux IoT en interrogeant l'API OpenAQ à intervalles réguliers.
Peut fonctionner avec :
  - schedule (simple, in-process)
  - CRON système (via python-crontab, pour la production)
"""

import sys
import time
import os
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv
import schedule
from loguru import logger

# --- Setup ---
# Charger .env
from dotenv import load_dotenv
load_dotenv(Path(__file__).parent / ".env")

sys.path.insert(0, str(Path(__file__).parent.parent))  # iot_pollution/
sys.path.insert(0, str(Path(__file__).parent.parent.parent))  # IOT/
from config import Config

logger.remove()
logger.add(sys.stderr, level=Config.LOG_LEVEL)


class PollutionScheduler:
    """
    Planificateur pour l'ingestion IoT de données de pollution.
    """

    def __init__(self):
        self.interval = Config.INGESTION_INTERVAL_MINUTES
        self.running = False

    # ------------------------------------------------------------------
    # Job d'ingestion
    # ------------------------------------------------------------------

    def ingestion_job(self):
        """
        Job exécuté périodiquement :
        1. Collecte les nouvelles données (Bronze)
        2. Nettoie et transforme (Silver)
        """
        logger.info(f"[{datetime.now().strftime('%H:%M:%S')}] Exécution du job d'ingestion IoT...")

        try:
            # Étape 1 : Bronze
            from bronze.collector import OpenAQCollector

            collector = OpenAQCollector()
            # Collecte complète 2021-2026
            df_raw = collector.collect_all()
            if not df_raw.empty:
                # Stocker par ville
                for city in df_raw["city"].unique():
                    city_df = df_raw[df_raw["city"] == city]
                    collector.store_bronze(city_df, city=city)

                # Étape 2 : Silver
                from silver.cleaner import SilverCleaner

                cleaner = SilverCleaner()
                df_clean = cleaner.clean(df_raw)
                if not df_clean.empty:
                    cleaner.store_silver_by_year_city(df_clean)

            logger.success(f"[{datetime.now().strftime('%H:%M:%S')}] Job terminé.")

        except Exception as e:
            logger.error(f"Erreur lors du job d'ingestion : {e}", exc_info=True)

    # ------------------------------------------------------------------
    # Mode Schedule (simple)
    # ------------------------------------------------------------------

    def start_schedule_mode(self):
        """
        Démarre le scheduler en mode 'schedule' (in-process).
        Simple, adapté pour le développement.
        """
        logger.info(f"Démarrage du scheduler IoT (intervalle : {self.interval} min)")
        logger.info("Appuyez sur Ctrl+C pour arrêter.")

        schedule.every(self.interval).minutes.do(self.ingestion_job)

        # Exécution immédiate au démarrage
        logger.info("Première exécution immédiate...")
        self.ingestion_job()

        self.running = True
        try:
            while self.running:
                schedule.run_pending()
                time.sleep(1)
        except KeyboardInterrupt:
            logger.info("Arrêt du scheduler demandé.")
            self.running = False

    # ------------------------------------------------------------------
    # Mode one-shot
    # ------------------------------------------------------------------

    def run_once(self):
        """Exécute une seule ingestion complète."""
        logger.info("Mode one-shot : exécution unique du pipeline IoT.")
        self.ingestion_job()



# ------------------------------------------------------------------
# Point d'entrée
# ------------------------------------------------------------------
if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="UrbanHub IoT Pollution Scheduler")
    parser.add_argument(
        "mode",
        nargs="?",
        default="once",
        choices=["once", "schedule", "install-cron", "remove-cron"],
        help="Mode d'exécution (défaut: once)",
    )
    args = parser.parse_args()

    scheduler = PollutionScheduler()

    if args.mode == "once":
        scheduler.run_once()
    elif args.mode == "schedule":
        scheduler.start_schedule_mode()
    elif args.mode == "install-cron":
        PollutionScheduler.install_system_cron()
    elif args.mode == "remove-cron":
        PollutionScheduler.remove_system_cron()
