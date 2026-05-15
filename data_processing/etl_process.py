from cfg.config import SOURCE_PATH, TARGET_PATH, TEMP_PATH, NUM_COLS, LIST_COLS
from helper.helper import _to_list, _serialize, _deserialize, _parquet_paths, _safe_val
from connections.mysql import get_engine
from sqlalchemy import text
from datetime import datetime
import pandas as pd
import json
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


def clean_data():
    df = pd.read_csv(SOURCE_PATH)
    str_cols = df.select_dtypes(include="object").columns
    df[str_cols] = df[str_cols].apply(lambda c: c.str.strip())

    df["ids"] = df["ids"].fillna("").astype(str)
    df_invalid = df[df["ids"] == ""].copy()
    df = df[df["ids"] != ""].copy()

    df["dates"] = pd.to_datetime(df["dates"], format="%d/%m/%Y", errors="coerce").dt.date

    for col in NUM_COLS:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    for col in LIST_COLS:
        df[col] = df[col].apply(_to_list)

    df = df.where(pd.notnull(df), None)
    df_clean = df.drop_duplicates(subset=["ids"], keep="first").copy()
    df_reject = pd.concat([df[df.duplicated(subset=["ids"], keep="first")], df_invalid]).copy()

    return df_clean, df_reject


def insert_df(df, table, ignore=False):
    df_copy = _serialize(df).where(pd.notnull(_serialize(df)), None)
    records = df_copy.to_dict(orient="records")
    if not records:
        return
    cols = df_copy.columns.tolist()
    prefix = "INSERT IGNORE" if ignore else "INSERT"
    with get_engine().begin() as conn:
        conn.execute(
            text(f"{prefix} INTO {table} ({', '.join(cols)}) VALUES ({', '.join(f':{c}' for c in cols)})"),
            records,
        )
    print(f"Inserted {table}: {len(df)} rows")


def export_files(df_clean, df_reject):
    os.makedirs(TARGET_PATH, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d%H%M%S")

    reject_csv = os.path.join(TARGET_PATH, f"data_reject_{ts}.csv")
    df_reject.to_csv(reject_csv, index=False)

    data_list = []
    for _, row in df_clean.iterrows():
        try:
            data_list.append({
                "dates": _safe_val(row, "dates", cast=str),
                "ids": _safe_val(row, "ids", cast=str),
                "names": str(row["names"]).upper() if not pd.isna(row["names"]) else None,
                "monthly_listeners": _safe_val(row, "monthly_listeners", cast=int),
                "popularity": _safe_val(row, "popularity", cast=int),
                "followers": _safe_val(row, "followers", cast=int),
                "genres": row["genres"] or [],
                "first_release": _safe_val(row, "first_release", cast=str, slice_end=4),
                "last_release": _safe_val(row, "last_release", cast=str, slice_end=4),
                "num_releases": _safe_val(row, "num_releases", cast=int),
                "num_tracks": _safe_val(row, "num_tracks", cast=int),
                "playlists_found": _safe_val(row, "playlists_found", cast=str),
                "feat_track_ids": row["feat_track_ids"] or [],
            })
        except Exception as e:
            print(f"Row error: {e}")

    json_path = os.path.join(TARGET_PATH, f"data_{ts}.json")
    with open(json_path, "w") as f:
        json.dump({"row_count": len(data_list), "data": data_list}, f, indent=4)

    print(f"Export → CSV: {reject_csv} | JSON: {json_path}")
    return reject_csv, json_path


def task_clean_data(**ctx):
    df_clean, df_reject = clean_data()

    total = len(df_clean) + len(df_reject)
    print(f"Clean: {len(df_clean)} ({len(df_clean)/total*100:.1f}%) | Reject: {len(df_reject)} ({len(df_reject)/total*100:.1f}%)")
    if len(df_reject) / total > 0.2:
        print(f"[WARNING] Reject ratio tinggi: {len(df_reject)/total*100:.1f}%")

    safe_run_id = ctx["run_id"].replace(":", "_").replace("+", "_").replace(" ", "_")
    clean_path = os.path.join(TEMP_PATH, f"{safe_run_id}_clean.parquet")
    reject_path = os.path.join(TEMP_PATH, f"{safe_run_id}_reject.parquet")

    os.makedirs(TEMP_PATH, exist_ok=True)
    _serialize(df_clean).to_parquet(clean_path, index=False)
    _serialize(df_reject).to_parquet(reject_path, index=False)

    ctx["ti"].xcom_push(key="clean_path", value=clean_path)
    ctx["ti"].xcom_push(key="reject_path", value=reject_path)
    ctx["ti"].xcom_push(key="clean_rows", value=len(df_clean))
    ctx["ti"].xcom_push(key="reject_rows", value=len(df_reject))


def insert_to_db(df_clean, df_reject):
    insert_df(df_clean, "data", ignore=True)
    insert_df(df_reject, "data_reject")
    print(f"Total → data: {len(df_clean)} rows | data_reject: {len(df_reject)} rows")


def task_insert_db(**ctx):
    ti  = ctx["ti"]
    clean_path = ti.xcom_pull(task_ids="clean_data", key="clean_path")
    reject_path = ti.xcom_pull(task_ids="clean_data", key="reject_path")

    insert_to_db(
        _deserialize(pd.read_parquet(clean_path)),
        _deserialize(pd.read_parquet(reject_path)),
    )


def task_export_files(**ctx):
    ti = ctx["ti"]
    clean_path = ti.xcom_pull(task_ids="clean_data", key="clean_path")
    reject_path = ti.xcom_pull(task_ids="clean_data", key="reject_path")

    reject_csv, json_path = export_files(
        _deserialize(pd.read_parquet(clean_path)),
        _deserialize(pd.read_parquet(reject_path)),
    )

    ti.xcom_push(key="reject_csv", value=reject_csv)
    ti.xcom_push(key="json_path", value=json_path)


def task_cleanup_prev(**ctx):
    if not os.path.exists(TEMP_PATH):
        print("Temp folder kosong, tidak ada yang dihapus.")
        return

    deleted = 0
    for filename in os.listdir(TEMP_PATH):
        if filename.endswith(".parquet"):
            path = os.path.join(TEMP_PATH, filename)
            os.remove(path)
            print(f"Deleted: {path}")
            deleted += 1

    print(f"Total deleted: {deleted} file(s)")
