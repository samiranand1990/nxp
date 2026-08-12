from src.silver.flows import transform_electricity_flows


def _bronze_record(datetime_str, imports, exports, ingestion_ts="2026-08-11T10:30:00+00:00"):
    return {
        "payload": {
            "zone": "FR",
            "history": [{"datetime": datetime_str, "import": imports, "export": exports}],
        },
        "source_url": "https://api.electricitymaps.com/v4/electricity-flows/latest?zone=FR",
        "ingestion_timestamp": ingestion_ts,
    }


def test_transform_electricity_flows_flattens_imports_and_exports(spark):
    record = _bronze_record(
        "2026-08-11T10:00:00.000Z",
        imports={"BE": 2389, "DE": 2577},
        exports={"IT-NO": 2093},
    )

    df = transform_electricity_flows(spark, [record])
    rows = {(r.direction, r.zone1, r.zone2): r for r in df.collect()}

    assert df.count() == 3
    assert rows[("import", "BE", "FR")].net_flow_mw == 2389.0
    assert rows[("import", "DE", "FR")].net_flow_mw == 2577.0
    assert rows[("export", "FR", "IT-NO")].net_flow_mw == 2093.0
    assert rows[("import", "BE", "FR")].datetime.isoformat() == "2026-08-11T10:00:00"

    expected_types = {
        "zone1": "string",
        "zone2": "string",
        "direction": "string",
        "net_flow_mw": "double",
    }
    actual_types = dict(df.dtypes)
    for column, expected_type in expected_types.items():
        assert actual_types[column] == expected_type


def test_transform_electricity_flows_dedupes(spark):
    records = [
        _bronze_record("2026-08-11T10:00:00.000Z", {"BE": 2389}, {}),
        _bronze_record(
            "2026-08-11T10:00:00.000Z", {"BE": 2389}, {}, ingestion_ts="2026-08-11T11:00:00+00:00"
        ),
    ]

    df = transform_electricity_flows(spark, records)

    assert df.count() == 1
