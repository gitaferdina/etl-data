from cfg.config import DATABASE_CONFIG as db
from sqlalchemy import create_engine, text
from urllib.parse import quote_plus


def get_engine():
    try:
        conn_db = f"{db['auth']}://{db['user']}:{quote_plus(db['password'])}@{db['host']}:{db['port']}/{db['dbname']}"
        engine = create_engine(conn_db, pool_recycle=3600, pool_pre_ping=True)

        return engine

    except Exception as e:
        raise Exception(f"get_engine error: {str(e)}")
