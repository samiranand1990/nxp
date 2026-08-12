from src.common.state import load_state, save_state


def test_load_state_returns_empty_dict_when_no_state_file_exists(tmp_path):
    assert load_state(str(tmp_path)) == {}


def test_save_state_then_load_state_roundtrips(tmp_path):
    save_state(str(tmp_path), {"electricity_mix": "2026-08-11T10:30:00+00:00"})

    state = load_state(str(tmp_path))

    assert state == {"electricity_mix": "2026-08-11T10:30:00+00:00"}


def test_save_state_merges_with_existing_state(tmp_path):
    save_state(str(tmp_path), {"electricity_mix": "2026-08-11T10:30:00+00:00"})
    save_state(str(tmp_path), {"electricity_flows": "2026-08-11T11:00:00+00:00"})

    state = load_state(str(tmp_path))

    assert state == {
        "electricity_mix": "2026-08-11T10:30:00+00:00",
        "electricity_flows": "2026-08-11T11:00:00+00:00",
    }
