import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.common.config import Config


def _session() -> requests.Session:
    session = requests.Session()
    retries = Retry(
        total=3,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    session.mount("https://", HTTPAdapter(max_retries=retries))
    return session


class ElectricityMapsClient:
    def __init__(self, config: Config = Config()):
        self.config = config
        self.session = _session()

    def _get(self, path: str, params: dict) -> tuple[dict, str]:
        url = f"{self.config.base_url}{path}"
        response = self.session.get(
            url,
            params=params,
            headers={"auth-token": self.config.api_key},
            timeout=10,
        )
        response.raise_for_status()
        full_url = response.url
        return response.json(), full_url

    def get_power_breakdown_latest(self, zone: str | None = None) -> tuple[dict, str]:
        return self._get("/power-breakdown/latest", {"zone": zone or self.config.zone})

    def get_power_exchange_latest(self, zone1: str, zone2: str) -> tuple[dict, str]:
        return self._get("/exchange/latest", {"zone1": zone1, "zone2": zone2})
