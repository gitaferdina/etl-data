from cfg.config import TEMP_PATH, LIST_COLS
from sqlalchemy import text
import pandas as pd
import json
import os


def _to_list(val):
    return [i.strip() for i in str(val).split(",")] if not pd.isna(val) else None


def _safe_val(row, col, cast=None, slice_end=None):
    val = row[col]
    if pd.isna(val):
        return None
    val = cast(val) if cast else val
    return str(val)[:slice_end] if slice_end else val


def _serialize(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for col in LIST_COLS:
        df[col] = df[col].apply(lambda x: json.dumps(x) if x is not None else None)
    return df


def _deserialize(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for col in LIST_COLS:
        df[col] = df[col].apply(lambda x: json.loads(x) if x is not None else None)
    return df


def _parquet_paths(run_id: str) -> dict:
    safe = run_id.replace(":", "_").replace("+", "_").replace(" ", "_")
    return {
        "clean":  os.path.join(TEMP_PATH, f"{safe}_clean.parquet"),
        "reject": os.path.join(TEMP_PATH, f"{safe}_reject.parquet"),
    }