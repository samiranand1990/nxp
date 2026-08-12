from datetime import datetime, timezone

from src.gold.daily_mix import build_daily_relative_mix
from src.silver.mix import RAW_SCHEMA


def _silver_row(zone, dt, energy_source, production_mw):
    return (zone, dt, energy_source, production_mw, "src_url", "2026-08-11T10:30:00")


def test_build_daily_relative_mix_computes_percentage_per_source_per_day(spark):
    rows = [
        _silver_row("FR", "2026-08-11T08:00:00", "nuclear", 300.0),
        _silver_row("FR", "2026-08-11T20:00:00", "nuclear", 500.0),
        _silver_row("FR", "2026-08-11T08:00:00", "wind", 200.0),
        _silver_row("FR", "2026-08-11T20:00:00", "wind", 0.0),
    ]
    silver_df = spark.createDataFrame(rows, schema=RAW_SCHEMA)

    df = build_daily_relative_mix(silver_df)
    rows_by_source = {r.energy_source: r for r in df.collect()}

    assert df.count() == 2
    assert rows_by_source["nuclear"].date.isoformat() == "2026-08-11"
    assert rows_by_source["nuclear"].zone == "FR"
    assert rows_by_source["nuclear"].percentage == 80.0
    assert rows_by_source["wind"].percentage == 20.0

    expected_columns = {"date", "zone", "energy_source", "percentage", "reference_timestamp"}
    assert expected_columns.issubset(set(df.columns))
