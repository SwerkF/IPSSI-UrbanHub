import glob
import json
import os
import sys
import pandas as pd
import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "common"))
from garage_storage import upload_directory

BRONZE_DIR = "bronze/batch_weather"
SILVER_DIR = "silver/batch_weather"
SILVER_S3_PREFIX = "silver/batch_weather"
UPLOAD_TO_S3 = True
CLEAN_ERRORS_FILE = "clean_errors.csv"

MISSING_SENTINELS = {"9999", "99999", "999999", "+9999", "-9999"}


def parse_composite_field(raw_value: str, value_index: int = 0, scale: float = 1.0):
    if pd.isna(raw_value):
        return np.nan
    parts = str(raw_value).split(",")
    if value_index >= len(parts):
        return np.nan
    val = parts[value_index].strip()
    if val in MISSING_SENTINELS or val == "":
        return np.nan
    try:
        return float(val) * scale
    except ValueError:
        return np.nan


def clean_file(filepath: str) -> pd.DataFrame:
    with open(filepath, "r", encoding="utf-8") as f:
        records = json.load(f)
    df = pd.DataFrame(records, dtype=str)

    out = pd.DataFrame()
    out["station_id"] = df.get("STATION")
    out["timestamp"] = pd.to_datetime(df.get("DATE"), errors="coerce", utc=True)

    if "TMP" in df.columns:
        out["temperature"] = df["TMP"].apply(lambda v: parse_composite_field(v, 0, 0.1))
    if "SLP" in df.columns:
        out["pressure"] = df["SLP"].apply(lambda v: parse_composite_field(v, 0, 0.1))
    if "VIS" in df.columns:
        out["visibility"] = df["VIS"].apply(lambda v: parse_composite_field(v, 0, 1.0))
    if "WND" in df.columns:
        out["wind_direction"] = df["WND"].apply(lambda v: parse_composite_field(v, 0, 1.0))
        out["wind_speed"] = df["WND"].apply(lambda v: parse_composite_field(v, 3, 0.1))

    if "AA1" in df.columns:
        out["precipitation"] = df["AA1"].apply(lambda v: parse_composite_field(v, 1, 0.1))
    else:
        out["precipitation"] = np.nan

    return out


def circular_mean_deg(series: pd.Series) -> float:
    valid = series.dropna()
    if valid.empty:
        return np.nan
    radians = np.radians(valid)
    sin_mean = np.sin(radians).mean()
    cos_mean = np.cos(radians).mean()
    return np.degrees(np.arctan2(sin_mean, cos_mean)) % 360


def write_silver_parquet(df: pd.DataFrame, base_dir: str):
    for (year, month), group in df.groupby(["year", "month"]):
        dir_path = os.path.join(base_dir, str(int(year)), f"{int(month):02d}")
        os.makedirs(dir_path, exist_ok=True)
        file_path = os.path.join(dir_path, "data.parquet")
        group.drop(columns=["year", "month"]).to_parquet(file_path, engine="pyarrow", index=False)


def main():
    files = glob.glob(os.path.join(BRONZE_DIR, "*", "*.json"))
    if not files:
        raise RuntimeError("Aucun fichier bronze trouvé.")

    frames = []
    errors = []
    for fp in files:
        try:
            frames.append(clean_file(fp))
        except Exception as e:
            errors.append((fp, str(e)))

    if errors:
        pd.DataFrame(errors, columns=["filepath", "error"]).to_csv(CLEAN_ERRORS_FILE, index=False)

    combined = pd.concat(frames, ignore_index=True)
    combined = combined.dropna(subset=["station_id", "timestamp"])

    combined = combined.groupby(["station_id", "timestamp"], as_index=False).agg({
        "temperature": "mean",
        "pressure": "mean",
        "visibility": "mean",
        "wind_direction": circular_mean_deg,
        "wind_speed": "mean",
        "precipitation": "mean",
    })

    combined["year"] = combined["timestamp"].dt.year
    combined["month"] = combined["timestamp"].dt.month
    write_silver_parquet(combined, SILVER_DIR)

    if UPLOAD_TO_S3:
        successes, failures = upload_directory(SILVER_DIR, SILVER_S3_PREFIX)
        if failures > 0:
            raise RuntimeError(f"{failures} échec(s) d'upload silver vers Garage.")


if __name__ == "__main__":
    main()