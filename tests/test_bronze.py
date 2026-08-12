import json
from datetime import datetime, timezone
from pathlib import Path

from src.ingestion.bronze import write_bronze


def test_write_bronze_stores_raw_payload_with_metadata_partitioned_by_ingestion_date(
    tmp_path,
):
    payload = {"zone": "FR", "powerProductionBreakdown": {"nuclear": 100}}
    ingestion_ts = datetime(2026, 8, 11, 10, 30, tzinfo=timezone.utc)

    write_bronze(
        payload=payload,
        stream_name="electricity_mix",
        source_url="https://api.electricitymap.org/v3/power-breakdown/latest?zone=FR",
        data_root=str(tmp_path),
        ingestion_ts=ingestion_ts,
    )

    partition_dir = (
        Path(tmp_path)
        / "bronze"
        / "electricity_mix"
        / "year=2026"
        / "month=08"
        / "day=11"
    )
    assert partition_dir.exists()

    json_files = list(partition_dir.glob("*.json"))
    assert len(json_files) == 1

    stored = json.loads(json_files[0].read_text())
    assert stored["payload"] == payload
    assert stored["source_url"].endswith("zone=FR")
    assert stored["ingestion_timestamp"] == ingestion_ts.isoformat()
