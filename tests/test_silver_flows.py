from src.silver.flows import transform_electricity_flows


def _bronze_record(datetime_str, net_flow, ingestion_ts="2026-08-11T10:30:00+00:00"):
    return {
        "payload": {
            "zone1": "FR",
            "zone2": "DE",
            "datetime": datetime_str,
            "netFlow": net_flow,
        },
        "source_url": "https://api.electricitymap.org/v3/exchange/history?zone1=FR&zone2=DE",
        "ingestion_timestamp": ingestion_ts,
    }


def test_transform_electricity_flows_flattens_and_types_and_dedupes(spark):
    records = [
        _bronze_record("2026-08-11T10:00:00.000Z", 120.5),
        # duplicate of the same (zone1, zone2, datetime) from a later poll
        _bronze_record("2026-08-11T10:00:00.000Z", 120.5, ingestion_ts="2026-08-11T11:00:00+00:00"),
    ]

    df = transform_electricity_flows(spark, records)

    assert df.count() == 1
    row = df.collect()[0]
    assert row.zone1 == "FR"
    assert row.zone2 == "DE"
    assert row.net_flow_mw == 120.5
    assert row.datetime.isoformat() == "2026-08-11T10:00:00"

    expected_types = {
        "zone1": "string",
        "zone2": "string",
        "net_flow_mw": "double",
    }
    actual_types = dict(df.dtypes)
    for column, expected_type in expected_types.items():
        assert actual_types[column] == expected_type
