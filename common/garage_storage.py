import os
from typing import List, Tuple

from dotenv import load_dotenv
import boto3
from botocore.config import Config

load_dotenv()

REQUIRED_ENV_VARS = [
    "IPSSI_S3_ENDPOINT",
    "IPSSI_S3_ACCESS_KEY",
    "IPSSI_S3_SECRET_KEY",
    "IPSSI_S3_BUCKET",
    "IPSSI_S3_REGION",
]


def _get_env(name: str) -> str:
    val = os.environ.get(name)
    if not val:
        raise EnvironmentError(
            f"Variable d'environnement {name} manquante. "
            f"Copie .env.example en .env, renseigne les valeurs, et charge-le "
            f"avant d'exécuter Airflow."
        )
    return val


_client = None


def get_s3_client():
    global _client
    if _client is not None:
        return _client

    for var in REQUIRED_ENV_VARS:
        _get_env(var)

    _client = boto3.client(
        "s3",
        endpoint_url=os.environ["IPSSI_S3_ENDPOINT"],
        aws_access_key_id=os.environ["IPSSI_S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["IPSSI_S3_SECRET_KEY"],
        region_name=os.environ["IPSSI_S3_REGION"],
        config=Config(s3={"addressing_style": "path"}),
    )
    return _client


def get_bucket() -> str:
    return _get_env("IPSSI_S3_BUCKET")


def upload_file(local_path: str, s3_key: str) -> Tuple[bool, str]:
    client = get_s3_client()
    bucket = get_bucket()
    try:
        client.upload_file(local_path, bucket, s3_key)
        return True, ""
    except Exception as e:
        return False, str(e)


def upload_directory(local_dir: str, s3_prefix: str) -> Tuple[int, int]:
    successes, failures = 0, 0
    for root, _, files in os.walk(local_dir):
        for fname in files:
            local_path = os.path.join(root, fname)
            rel_path = os.path.relpath(local_path, local_dir)
            s3_key = f"{s3_prefix.rstrip('/')}/{rel_path.replace(os.sep, '/')}"
            ok, err = upload_file(local_path, s3_key)
            if ok:
                successes += 1
            else:
                failures += 1
                print(f"  échec upload {local_path} -> {s3_key} : {err}")
    return successes, failures


def download_object_to_file(s3_key: str, local_path: str) -> None:
    client = get_s3_client()
    bucket = get_bucket()
    os.makedirs(os.path.dirname(local_path), exist_ok=True)
    client.download_file(bucket, s3_key, local_path)


def upload_fileobj(file_obj, s3_key: str) -> None:
    client = get_s3_client()
    bucket = get_bucket()
    client.upload_fileobj(file_obj, bucket, s3_key)


def list_common_prefixes(prefix: str, delimiter: str = "/") -> List[str]:
    client = get_s3_client()
    bucket = get_bucket()
    paginator = client.get_paginator("list_objects_v2")
    page_iterator = paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter=delimiter)

    prefixes: List[str] = []
    for page in page_iterator:
        for item in page.get("CommonPrefixes", []):
            value = item.get("Prefix")
            if value:
                prefixes.append(value)

    return prefixes


def list_object_keys(prefix: str) -> List[str]:
    client = get_s3_client()
    bucket = get_bucket()
    paginator = client.get_paginator("list_objects_v2")
    page_iterator = paginator.paginate(Bucket=bucket, Prefix=prefix)

    keys: List[str] = []
    for page in page_iterator:
        for item in page.get("Contents", []):
            key = item.get("Key")
            if key:
                keys.append(key)

    return keys
