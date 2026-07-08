#!/usr/bin/env python3
"""
UrbanHub - S3 / MinIO Manager (Common)
Gestionnaire de stockage Data Lake sur S3 compatible (MinIO, Garage, etc.).

Basé sur les paramètres de garage_storage.py (common/IPSSI_S3_*).

Architecture en couches :
  bronze/iot_pollution/ → données brutes (raw)
  silver/iot_pollution/ → données nettoyées
  gold/iot_pollution/   → agrégats & indicateurs
"""

import json
import os
import io
from datetime import datetime, timezone
from typing import Optional

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config
from loguru import logger


class S3Manager:
    """
    Client S3 unifié pour le Data Lake UrbanHub.
    Utilise les variables IPSSI_S3_* et le même pattern que common/garage_storage.py.
    """

    LAYERS = ["bronze", "silver", "gold"]

    def __init__(self):
        self.endpoint_url = os.environ.get("IPSSI_S3_ENDPOINT", "")
        self.access_key = os.environ.get("IPSSI_S3_ACCESS_KEY", "")
        self.secret_key = os.environ.get("IPSSI_S3_SECRET_KEY", "")
        self.bucket = os.environ.get("IPSSI_S3_BUCKET", "urbanhub-datalake")
        self.region = os.environ.get("IPSSI_S3_REGION", "fr-par")
        self._client = None
        self._ensure_bucket()

    @property
    def client(self):
        """Client S3 lazy-loadé."""
        if self._client is None:
            self._client = boto3.client(
                "s3",
                endpoint_url=self.endpoint_url,
                aws_access_key_id=self.access_key,
                aws_secret_access_key=self.secret_key,
                region_name=self.region,
                config=Config(s3={"addressing_style": "path"}),
            )
            logger.info(f"Connecté au S3 | bucket={self.bucket}")
        return self._client

    def _ensure_bucket(self):
        """Crée le bucket s'il n'existe pas."""
        try:
            self.client.head_bucket(Bucket=self.bucket)
        except Exception:
            self.client.create_bucket(Bucket=self.bucket)
            logger.info(f"Bucket créé : {self.bucket}")

    # ------------------------------------------------------------------
    # Construction de clé S3
    # ------------------------------------------------------------------

    def _build_key(self, layer: str, source: str, filename: str, city: str = "") -> str:
        """
        Construit la clé S3 selon la convention :
        {layer}/iot_pollution/{city}/{filename}
        Ex: bronze/iot_pollution/2021/paris/pollution_raw_20260708.json
        """
        city_part = f"{city}/" if city else ""
        return f"{layer}/iot_pollution/{city_part}{filename}"

    # ------------------------------------------------------------------
    # Méthodes d'écriture
    # ------------------------------------------------------------------

    def write_json(
        self,
        df: pd.DataFrame,
        layer: str,
        source: str,
        filename: str,
        city: str = "",
    ) -> str:
        """Écrit un DataFrame en JSON (records orient) dans le Data Lake."""
        if layer not in self.LAYERS:
            raise ValueError(f"Layer invalide : {layer}. Choisir parmi {self.LAYERS}")

        key = self._build_key(layer, source, f"{filename}.json", city=city)
        buf = io.StringIO()
        df.to_json(buf, orient="records", force_ascii=False, date_format="iso")
        self.client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=buf.getvalue().encode("utf-8"),
        )
        logger.info(f"[{layer.upper()}] JSON écrit : s3://{self.bucket}/{key} ({len(df)} lignes)")
        return key

    def write_csv(
        self,
        df: pd.DataFrame,
        layer: str,
        source: str,
        filename: str,
        city: str = "",
    ) -> str:
        """Écrit un DataFrame en CSV dans le Data Lake (couche Bronze)."""
        if layer not in self.LAYERS:
            raise ValueError(f"Layer invalide : {layer}. Choisir parmi {self.LAYERS}")

        key = self._build_key(layer, source, f"{filename}.csv", city=city)
        buf = io.StringIO()
        buf = io.StringIO()
        df.to_csv(buf, index=False)
        self.client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=buf.getvalue().encode("utf-8"),
        )
        logger.info(f"[{layer.upper()}] CSV écrit : s3://{self.bucket}/{key} ({len(df)} lignes)")
        return key

    def write_dataframe(
        self,
        df: pd.DataFrame,
        layer: str,
        source: str,
        filename: str,
        partition_cols: Optional[list] = None,
        city: str = "",
    ) -> str:
        """Écrit un DataFrame en Parquet partitionné dans le Data Lake."""
        if layer not in self.LAYERS:
            raise ValueError(f"Layer invalide : {layer}. Choisir parmi {self.LAYERS}")

        key = self._build_key(layer, source, f"{filename}.parquet", city=city)

        table = pa.Table.from_pandas(df)

        buf = io.BytesIO()
        if partition_cols:
            pq.write_to_dataset(table, buf, partition_cols=partition_cols, compression="snappy")
        else:
            pq.write_table(table, buf, compression="snappy")

        buf.seek(0)
        self.client.put_object(Bucket=self.bucket, Key=key, Body=buf.getvalue())

        logger.info(f"[{layer.upper()}] Écrit : s3://{self.bucket}/{key} ({len(df)} lignes)")
        return key

    # ------------------------------------------------------------------
    # Méthodes de lecture
    # ------------------------------------------------------------------

    def read_dataframe(self, layer: str, prefix: str = "") -> pd.DataFrame:
        """Lit les fichiers (JSON, CSV ou Parquet) d'une couche."""
        base_prefix = f"{layer}/iot_pollution/"
        if prefix:
            base_prefix = f"{base_prefix}{prefix}"

        objects = self.client.list_objects_v2(Bucket=self.bucket, Prefix=base_prefix)

        dfs = []
        for obj in objects.get("Contents", []):
            key = obj["Key"]
            resp = self.client.get_object(Bucket=self.bucket, Key=key)
            raw = resp["Body"].read()

            if key.endswith(".parquet"):
                df = pd.read_parquet(io.BytesIO(raw))
            elif key.endswith(".json"):
                df = pd.read_json(io.BytesIO(raw), orient="records")
            elif key.endswith(".csv"):
                df = pd.read_csv(io.BytesIO(raw))
            else:
                continue

            dfs.append(df)

        if not dfs:
            logger.warning(f"Aucun fichier trouvé dans s3://{self.bucket}/{base_prefix}")
            return pd.DataFrame()

        result = pd.concat(dfs, ignore_index=True)
        logger.info(f"[{layer.upper()}] Lu : s3://{self.bucket}/{base_prefix} ({len(result)} lignes)")
        return result

    # ------------------------------------------------------------------
    # Utilitaires
    # ------------------------------------------------------------------

    def list_objects(self, layer: str) -> list:
        """Liste les objets d'une couche."""
        prefix = f"{layer}/iot_pollution/"
        objects = self.client.list_objects_v2(Bucket=self.bucket, Prefix=prefix)
        return [obj["Key"] for obj in objects.get("Contents", [])]

    def object_exists(self, key: str) -> bool:
        """Vérifie si un objet existe."""
        try:
            self.client.head_object(Bucket=self.bucket, Key=key)
            return True
        except Exception:
            return False

    def delete_layer(self, layer: str):
        """Supprime tous les objets d'une couche (⚠ dangereux)."""
        prefix = f"{layer}/iot_pollution/"
        objects = self.client.list_objects_v2(Bucket=self.bucket, Prefix=prefix)
        if "Contents" in objects:
            delete_keys = [{"Key": obj["Key"]} for obj in objects["Contents"]]
            self.client.delete_objects(Bucket=self.bucket, Delete={"Objects": delete_keys})
            logger.warning(f"Supprimé : {len(delete_keys)} objets dans {prefix}")


# ------------------------------------------------------------------
# Singleton global
# ------------------------------------------------------------------
_s3_instance: Optional[S3Manager] = None


def get_s3_manager() -> S3Manager:
    """Retourne l'instance unique du S3Manager."""
    global _s3_instance
    if _s3_instance is None:
        _s3_instance = S3Manager()
    return _s3_instance
