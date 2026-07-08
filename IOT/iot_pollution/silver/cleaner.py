"""
UrbanHub - IoT Pollution Module
Couche SILVER : Nettoyage, typage et enrichissement des données.

Transformations :
  - Conversion du timestamp en datetime UTC
  - Conversion des unités (standardisation)
  - Suppression des doublons
  - Gestion des valeurs aberrantes (outliers)
  - Gestion des valeurs manquantes
  - Validation des coordonnées GPS
  - Partitionnement par ville/date
"""

import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Optional

import numpy as np
import pandas as pd
from loguru import logger

# --- Setup ---
sys.path.insert(0, str(Path(__file__).parent.parent))
from config import Config
from utils.s3_manager import get_s3_manager

logger.remove()
logger.add(sys.stderr, level=Config.LOG_LEVEL)

SOURCE_NAME = "openaq"

# Unités standard par polluant
STANDARD_UNITS = {
    "pm25": "µg/m³",
    "pm10": "µg/m³",
    "o3": "µg/m³",
    "no2": "µg/m³",
    "co": "mg/m³",
}

# Seuils de valeurs aberrantes (99e percentile attendu max)
OUTLIER_THRESHOLDS = {
    "pm25": 500,    # µg/m³
    "pm10": 600,    # µg/m³
    "o3": 300,      # µg/m³
    "no2": 400,     # µg/m³
    "co": 50,       # mg/m³
}

# Valeurs minimales physiologiquement impossibles
MIN_THRESHOLDS = {
    "pm25": 0,
    "pm10": 0,
    "o3": 0,
    "no2": 0,
    "co": 0,
}


class SilverCleaner:
    """
    Nettoie et transforme les données brutes (Bronze → Silver).
    """

    def __init__(self):
        self.s3 = get_s3_manager()

    # ------------------------------------------------------------------
    # Lecture Bronze
    # ------------------------------------------------------------------

    def read_bronze(self) -> pd.DataFrame:
        """Lit toutes les données de la couche Bronze (toutes les villes)."""
        logger.info("Lecture de la couche Bronze...")
        df = self.s3.read_dataframe(layer="bronze")

        if df.empty:
            logger.warning("Couche Bronze vide.")
        else:
            logger.info(f"  → {len(df)} lignes lues depuis Bronze")

        return df

    # ------------------------------------------------------------------
    # Nettoyage
    # ------------------------------------------------------------------

    def clean(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Pipeline de nettoyage complet.

        Args:
            df: DataFrame brut depuis Bronze

        Returns:
            DataFrame nettoyé (Silver)
        """
        if df.empty:
            return df

        initial_count = len(df)
        logger.info(f"Début nettoyage — {initial_count} lignes")
        logger.info(f"  Colonnes: {list(df.columns)}")
        logger.info(f"  Timestamp sample: {df['timestamp'].head(3).tolist()}")
        logger.info(f"  Value sample: {df['value'].head(3).tolist()}")
        logger.info(f"  Longitude dtype={df['longitude'].dtype}, sample: {df['longitude'].head(3).tolist()}")
        logger.info(f"  Latitude dtype={df['latitude'].dtype}, sample: {df['latitude'].head(3).tolist()}")

        def _log_step(name, before):
            after = len(df)
            if after != before:
                logger.info(f"  {name}: {before} → {after} ({before - after} supprimées)")
            return after

        count = initial_count

        # 1. Conversion du timestamp
        df = self._clean_timestamp(df)
        count = _log_step("Timestamps", count)

        # 2. Suppression des doublons exacts
        df = self._drop_duplicates(df)
        count = _log_step("Doublons", count)

        # 3. Conversion des unités
        df = self._standardize_units(df)
        count = _log_step("Unités", count)

        # 4. Conversion des types
        df = self._cast_types(df)
        count = _log_step("Types", count)

        # 5. Validation GPS
        df = self._validate_coordinates(df)
        count = _log_step("GPS", count)

        # 6. Suppression des valeurs aberrantes
        df = self._remove_outliers(df)
        count = _log_step("Outliers", count)

        # 7. Gestion des valeurs manquantes
        df = self._handle_missing(df)
        count = _log_step("Missing", count)

        # 8. Ajout de colonnes dérivées (enrichissement)
        df = self._enrich(df)

        final_count = len(df)
        removed = initial_count - final_count
        logger.info(
            f"Nettoyage terminé : {final_count} lignes conservées "
            f"({removed} supprimées, {removed / max(initial_count, 1) * 100:.1f}%)"
        )

        return df

    def _clean_timestamp(self, df: pd.DataFrame) -> pd.DataFrame:
        """Convertit le timestamp en datetime UTC et supprime les lignes invalides."""
        logger.debug("  → Conversion des timestamps...")

        df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce", utc=True)

        # Supprimer les timestamps invalides ou futurs
        before = len(df)
        df = df.dropna(subset=["timestamp"])
        future_mask = df["timestamp"] > datetime.now(timezone.utc)
        df = df[~future_mask]
        logger.debug(f"    Timestamps invalides/futurs supprimés : {before - len(df)}")

        return df

    def _drop_duplicates(self, df: pd.DataFrame) -> pd.DataFrame:
        """Supprime les doublons exacts (même sensor, timestamp, pollutant)."""
        before = len(df)
        # Garder le premier seulement (les données horaires sont uniques par nature)
        subset_cols = ["sensor_id", "timestamp", "pollutant", "city", "location_name"]
        if all(c in df.columns for c in subset_cols):
            df = df.drop_duplicates(subset=subset_cols, keep="first")
        else:
            df = df.drop_duplicates(keep="first")
        logger.debug(f"    Doublons supprimés : {before - len(df)}")
        return df

    def _standardize_units(self, df: pd.DataFrame) -> pd.DataFrame:
        """Convertit les valeurs vers des unités standard."""
        logger.debug("  → Standardisation des unités...")

        for pollutant, target_unit in STANDARD_UNITS.items():
            mask = df["pollutant"] == pollutant

            if pollutant == "co":
                # Conversion ppm → mg/m³ si nécessaire (approx: 1 ppm CO = 1.145 mg/m³ à 25°C)
                ppm_mask = mask & (df["unit"].str.lower().str.contains("ppm", na=False))
                df.loc[ppm_mask, "value"] = df.loc[ppm_mask, "value"] * 1.145
                df.loc[ppm_mask, "unit"] = "mg/m³"

            # Uniformiser les unités pour l'affichage
            df.loc[mask, "unit"] = target_unit

        return df

    def _cast_types(self, df: pd.DataFrame) -> pd.DataFrame:
        """Assure les bons types de données."""
        logger.debug("  → Typage des colonnes...")

        df["sensor_id"] = df["sensor_id"].astype(str)
        df["value"] = pd.to_numeric(df["value"], errors="coerce")
        df["longitude"] = pd.to_numeric(df["longitude"], errors="coerce")
        df["latitude"] = pd.to_numeric(df["latitude"], errors="coerce")
        df["pollutant"] = df["pollutant"].astype("category")
        df["city"] = df["city"].astype("category")
        if "unit" in df.columns:
            df["unit"] = df["unit"].astype(str)

        return df

    def _validate_coordinates(self, df: pd.DataFrame) -> pd.DataFrame:
        """Valide et nettoie les coordonnées GPS (accepte tout, loggue seulement)."""
        logger.debug("  → Validation GPS...")

        before = len(df)

        # Accepter TOUTES les coordonnées, même NaN ou hors France
        # (certains capteurs n'ont pas de coordonnées précises)
        lat_ok = df["latitude"].isna() | ((df["latitude"] >= -90) & (df["latitude"] <= 90))
        lon_ok = df["longitude"].isna() | ((df["longitude"] >= -180) & (df["longitude"] <= 180))

        df = df[lat_ok & lon_ok]

        dropped = before - len(df)
        if dropped > 0:
            logger.warning(f"    Coordonnées invalides supprimées : {dropped}")
        return df

    def _remove_outliers(self, df: pd.DataFrame) -> pd.DataFrame:
        """Supprime les valeurs aberrantes par polluant."""
        logger.debug("  → Suppression des outliers...")

        before = len(df)

        for pollutant, max_val in OUTLIER_THRESHOLDS.items():
            min_val = MIN_THRESHOLDS.get(pollutant, 0)
            mask = df["pollutant"] == pollutant

            # Filtrer les valeurs hors seuils
            outlier_mask = mask & ((df["value"] > max_val) | (df["value"] < min_val))
            df = df[~outlier_mask]

        logger.debug(f"    Outliers supprimés : {before - len(df)}")
        return df

    def _handle_missing(self, df: pd.DataFrame) -> pd.DataFrame:
        """Gère les valeurs manquantes."""
        logger.debug("  → Gestion des valeurs manquantes...")

        # Supprimer les lignes sans valeur de mesure
        df = df.dropna(subset=["value"])

        # Pour les coordonnées manquantes, on pourrait les inférer depuis d'autres
        # mesures du même sensor, mais ici on les garde telles quelles
        # (elles ont déjà été filtrées dans _validate_coordinates)

        return df

    def _enrich(self, df: pd.DataFrame) -> pd.DataFrame:
        """Ajoute des colonnes dérivées utiles pour l'analyse."""
        logger.debug("  → Enrichissement...")

        # Extraire des composantes temporelles
        df["year"] = df["timestamp"].dt.year
        df["month"] = df["timestamp"].dt.month
        df["day"] = df["timestamp"].dt.day
        df["hour"] = df["timestamp"].dt.hour
        df["weekday"] = df["timestamp"].dt.weekday  # 0 = lundi
        df["is_weekend"] = df["weekday"] >= 5

        # Saison météorologique
        df["season"] = df["month"].map(
            {
                12: "hiver", 1: "hiver", 2: "hiver",
                3: "printemps", 4: "printemps", 5: "printemps",
                6: "été", 7: "été", 8: "été",
                9: "automne", 10: "automne", 11: "automne",
            }
        )

        # Période de la journée
        df["day_period"] = pd.cut(
            df["hour"],
            bins=[-1, 6, 12, 18, 24],
            labels=["nuit", "matin", "après-midi", "soir"],
        )

        return df

    # ------------------------------------------------------------------
    # Stockage Silver (1 Parquet par année/ville, comme le Bronze)
    # ------------------------------------------------------------------

    def store_silver(self, df: pd.DataFrame, year: int = 0, city: str = ""):
        """Stocke les données nettoyées dans la couche Silver (Parquet par année/ville)."""
        if df.empty:
            return

        timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        # Même structure que Bronze : silver/iot_pollution/2021/paris/file.parquet
        subfolder = f"{year}/{city.lower().replace(' ', '_')}" if year and city else ""
        key = self.s3.write_dataframe(
            df=df,
            layer="silver",
            source=SOURCE_NAME,
            filename=f"pollution_clean_{timestamp}",
            city=subfolder,
        )
        logger.info(f"Silver stocké → s3://{Config.S3_BUCKET}/{key} ({len(df)} lignes)")

    def store_silver_by_year_city(self, df: pd.DataFrame):
        """Stocke 1 Parquet par année et par ville (même arborescence que Bronze)."""
        if df.empty:
            logger.warning("Aucune donnée à stocker en Silver.")
            return

        # S'assurer que les colonnes year et city existent
        if "year" not in df.columns:
            df["year"] = df["timestamp"].dt.year

        for year in sorted(df["year"].unique()):
            year_df = df[df["year"] == year]
            for city in sorted(year_df["city"].unique()):
                city_df = year_df[year_df["city"] == city]
                self.store_silver(city_df, year=int(year), city=str(city))

    # ------------------------------------------------------------------
    # Exécution
    # ------------------------------------------------------------------

    def run(self):
        """Exécute le pipeline complet Bronze → Silver."""
        logger.info("=" * 60)
        logger.info("Démarrage pipeline Bronze → Silver")
        logger.info("=" * 60)

        df_raw = self.read_bronze()
        df_clean = self.clean(df_raw)
        self.store_silver_by_year_city(df_clean)

        logger.info("=" * 60)
        logger.info("Pipeline Silver terminé.")
        logger.info("=" * 60)
        return df_clean


# ------------------------------------------------------------------
# Point d'entrée
# ------------------------------------------------------------------
if __name__ == "__main__":
    cleaner = SilverCleaner()
    cleaner.run()
