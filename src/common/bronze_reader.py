import json
from pathlib import Path


def read_bronze(data_root: str, stream_name: str, since: str | None = None) -> list[dict]:
    """Load raw bronze records for a stream, optionally only those ingested after `since` (ISO timestamp)."""
    stream_dir = Path(data_root) / "bronze" / stream_name
    if not stream_dir.exists():
        return []

    records = [json.loads(p.read_text()) for p in sorted(stream_dir.rglob("*.json"))]
    if since is None:
        return records
    return [r for r in records if r["ingestion_timestamp"] > since]
