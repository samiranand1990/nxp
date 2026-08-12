from src.silver.mix import transform_electricity_mix


def _bronze_record(datetime_str, mix, ingestion_ts="2026-08-11T10:30:00+00:00"):
    return {
        "payload": {
            "zone": "FR",
            "history": [{"datetime": datetime_str, "mix": mix}],
        },
        "source_url": "https://api.electricitymaps.com/v4/electricity-mix/latest?zone=FR",
        "ingestion_timestamp": ingestion_ts,
    }


def test_transform_electricity_mix_flattens_and_types_and_dedupes(spark):
    mix = {"nuclear": 45000, "wind": 3000}
    records = [
        _bronze_record("2026-08-11T10:00:00.000Z", mix),
        # duplicate of the same (zone, datetime, energy_source) from a later poll
        _bronze_record("2026-08-11T10:00:00.000Z", mix, ingestion_ts="2026-08-11T11:00:00+00:00"),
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
    mix = {"nuclear": 45000, "wind": 3000, "geothermal": None}
    record = _bronze_record("2026-08-11T10:00:00.000Z", mix)

    df = transform_electricity_mix(spark, [record])

    assert df.count() == 2
    assert "geothermal" not in [r.energy_source for r in df.collect()]


def test_transform_electricity_mix_ignores_flows_key_and_flattens_storage_charge_discharge(spark):
    mix = {
        "nuclear": 33058.11,
        "hydro storage": {"charge": None, "discharge": 1007.5},
        "battery storage": {"charge": 12.0, "discharge": None},
        "flows": {"exports": 10936, "imports": 272},
    }
    record = _bronze_record("2026-08-11T10:00:00.000Z", mix)

    df = transform_electricity_mix(spark, [record])
    sources = {r.energy_source: r.production_mw for r in df.collect()}

    assert "flows" not in sources
    assert "exports" not in sources
    assert sources["hydro storage_discharge"] == 1007.5
    assert "hydro storage_charge" not in sources
    assert sources["battery storage_charge"] == 12.0
    assert "battery storage_discharge" not in sources
