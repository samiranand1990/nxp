from src.silver.mix import transform_electricity_mix


def _bronze_record(datetime_str, nuclear, wind, ingestion_ts="2026-08-11T10:30:00+00:00"):
    return {
        "payload": {
            "zone": "FR",
            "datetime": datetime_str,
            "powerProductionBreakdown": {"nuclear": nuclear, "wind": wind},
        },
        "source_url": "https://api.electricitymap.org/v3/power-breakdown/history?zone=FR",
        "ingestion_timestamp": ingestion_ts,
    }


def test_transform_electricity_mix_flattens_and_types_and_dedupes(spark):
    records = [
        _bronze_record("2026-08-11T10:00:00.000Z", 45000, 3000),
        # duplicate of the same (zone, datetime, energy_source) from a later poll
        _bronze_record("2026-08-11T10:00:00.000Z", 45000, 3000, ingestion_ts="2026-08-11T11:00:00+00:00"),
    ]

    df = transform_electricity_mix(spark, records)
    rows = {(r.zone, r.energy_source): r for r in df.collect()}

    assert df.count() == 2
    assert rows[("FR", "nuclear")].production_mw == 45000.0
    assert rows[("FR", "wind")].production_mw == 3000.0
    assert rows[("FR", "nuclear")].datetime.isoformat() == "2026-08-11T10:00:00"

    expected_types = {
        "zone": "string",
        "energy_source": "string",
        "production_mw": "double",
    }
    actual_types = dict(df.dtypes)
    for column, expected_type in expected_types.items():
        assert actual_types[column] == expected_type


def test_transform_electricity_mix_skips_null_production_values(spark):
    record = _bronze_record("2026-08-11T10:00:00.000Z", 45000, 3000)
    record["payload"]["powerProductionBreakdown"]["geothermal"] = None

    df = transform_electricity_mix(spark, [record])

    assert df.count() == 2
    assert "geothermal" not in [r.energy_source for r in df.collect()]
