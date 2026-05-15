import os
from dotenv import load_dotenv

load_dotenv()

BASE_PATH = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SOURCE_PATH = os.path.join(BASE_PATH, "source", "scrap.csv")
TARGET_PATH = os.path.join(BASE_PATH, "target")
TEMP_PATH = os.path.join(BASE_PATH, "temp")

DATABASE_CONFIG = {
    "auth": os.getenv("DB_AUTH", "mysql+pymysql"),
    "user": os.getenv("DB_USER", "user"),
    "password": os.getenv("DB_PASSWORD", "user1234"),
    "host": os.getenv("DB_HOST", "mysql"),
    "port": os.getenv("DB_PORT", "3306"),
    "dbname": os.getenv("DB_NAME", "etl_data"),
}

NUM_COLS  = ["monthly_listeners", "popularity", "followers", "num_releases", "num_tracks"]
LIST_COLS = ["genres", "feat_track_ids"]