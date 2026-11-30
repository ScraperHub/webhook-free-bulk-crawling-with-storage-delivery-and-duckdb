from __future__ import annotations

import base64
import gzip
import sys
from pathlib import Path

FINAL_DIR = Path(__file__).resolve().parents[1]
if str(FINAL_DIR) not in sys.path:
    sys.path.insert(0, str(FINAL_DIR))


def encode_body(text: str) -> str:
    return base64.b64encode(gzip.compress(text.encode("utf-8"))).decode("ascii")
