import os

from dotenv import load_dotenv

load_dotenv()


class Config:
    api_key = os.environ.get("ELECTRICITY_MAPS_API_KEY", "")
    zone = os.environ.get("ELECTRICITY_MAPS_ZONE", "FR")
    data_root = os.environ.get("DATA_ROOT", "data")
    base_url = "https://api.electricitymaps.com/v4"
