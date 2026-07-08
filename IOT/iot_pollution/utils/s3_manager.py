"""
UrbanHub - IoT Pollution Module
Utils : gestionnaire S3 local (ré-export du common)
"""

import sys
from pathlib import Path

# Ajouter IOT/ au PYTHONPATH
IOT_ROOT = Path(__file__).parent.parent.parent
sys.path.insert(0, str(IOT_ROOT))

from common.s3_manager import S3Manager, get_s3_manager

__all__ = ["S3Manager", "get_s3_manager"]
