from src.gold.daily_net_flows import build_daily_net_exports, build_daily_net_imports
from src.silver.flows import RAW_SCHEMA


def _silver_row(zone1, zone2, direction, dt, net_flow_mw):
    return (zone1, zone2, direction, dt, net_flow_mw, "src_url", "2026-08-11T10:30:00")


def test_build_daily_net_imports_sums_mw_readings_into_daily_mwh_by_source_zone(spark):
    rows = [
        _silver_row("BE", "FR", "import", "2026-08-11T08:00:00", 300.0),
        _silver_row("BE", "FR", "import", "2026-08-11T20:00:00", 500.0),
        _silver_row("DE", "FR", "import", "2026-08-11T08:00:00", 100.0),
        _silver_row("BE", "FR", "export", "2026-08-11T08:00:00", 9999.0),  # wrong direction, must be excluded
    ]
    silver_df = spark.createDataFrame(rows, schema=RAW_SCHEMA)

    df = build_daily_net_imports(silver_df)
    rows_by_zone = {r.source_zone: r for r in df.collect()}

    assert df.count() == 2
    assert rows_by_zone["BE"].destination_zone == "FR"
    assert rows_by_zone["BE"].net_mwh == 800.0
    assert rows_by_zone["BE"].date.isoformat() == "2026-08-11"
    assert rows_by_zone["DE"].net_mwh == 100.0

    expected_columns = {"date", "source_zone", "destination_zone", "net_mwh", "reference_timestamp"}
    assert expected_columns.issubset(set(df.columns))


def test_build_daily_net_exports_sums_mw_readings_into_daily_mwh_by_destination_zone(spark):
    rows = [
        _silver_row("FR", "IT-NO", "export", "2026-08-11T08:00:00", 200.0),
        _silver_row("FR", "IT-NO", "export", "2026-08-11T20:00:00", 400.0),
        _silver_row("BE", "FR", "import", "2026-08-11T08:00:00", 9999.0),  # wrong direction, must be excluded
    ]
    silver_df = spark.createDataFrame(rows, schema=RAW_SCHEMA)

    df = build_daily_net_exports(silver_df)
    row = df.collect()[0]

    assert df.count() == 1
    assert row.source_zone == "FR"
    assert row.destination_zone == "IT-NO"
    assert row.net_mwh == 600.0

    expected_columns = {"date", "source_zone", "destination_zone", "net_mwh", "reference_timestamp"}
    assert expected_columns.issubset(set(df.columns))
