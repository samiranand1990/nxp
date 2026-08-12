import json
from pathlib import Path


def _state_path(data_root: str) -> Path:
    return Path(data_root) / "_state.json"


def load_state(data_root: str) -> dict:
    """Load the pipeline's incremental-processing watermark (last processed ingestion timestamp per stream)."""
    path = _state_path(data_root)
    if not path.exists():
        return {}
    return json.loads(path.read_text())


def save_state(data_root: str, updates: dict) -> None:
    path = _state_path(data_root)
    path.parent.mkdir(parents=True, exist_ok=True)
    state = load_state(data_root)
    state.update(updates)
    path.write_text(json.dumps(state))
