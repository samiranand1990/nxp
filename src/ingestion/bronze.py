import json
import uuid
from datetime import datetime
from pathlib import Path


def write_bronze(
    payload: dict,
    stream_name: str,
    source_url: str,
    data_root: str,
    ingestion_ts: datetime,
) -> Path:
    """Store a raw API payload exactly as received, with minimal metadata."""
    partition_dir = (
        Path(data_root)
        / "bronze"
        / stream_name
        / f"year={ingestion_ts:%Y}"
        / f"month={ingestion_ts:%m}"
        / f"day={ingestion_ts:%d}"
    )
    partition_dir.mkdir(parents=True, exist_ok=True)

    record = {
        "payload": payload,
        "source_url": source_url,
        "ingestion_timestamp": ingestion_ts.isoformat(),
    }

    file_path = partition_dir / f"{uuid.uuid4()}.json"
    file_path.write_text(json.dumps(record))
    return file_path
