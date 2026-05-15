# ETL Scrap Pipeline

An Apache Airflow-based ETL pipeline to process artist data from a CSV file, store it in MySQL, and export the results to CSV and JSON.

---

## Folder Structure

```
etl-data/
├── cfg/
│   └── config.py               # constants: paths, DB config, column names
├── connections/
│   └── mysql.py                # SQLAlchemy connection to MySQL
├── dags/
│   └── etl_dags.py             # DAG definition
├── data_processing/
│   └── etl_process.py          # core ETL logic + Airflow task functions
├── helper/
│   ├── __init__.py
│   └── helper.py               # helper functions: serialize, deserialize, etc.
├── plugins/                    # Airflow plugins (empty)
├── source/
│   └── scrap.csv               # input file
├── target/                     # output: reject CSV + JSON (auto generated)
├── temp/                       # parquet temp files (auto generated)
├── .env                        # environment variables
├── Dockerfile                  # custom Airflow image
├── docker-compose.yaml         # service definitions
├── init.sql                    # MySQL table DDL
└── requirements.txt            # Python dependencies
```

---

## Pipeline Flow

```
cleanup_prev → clean_data → insert_db → export_files
```

| Task | Description |
|---|---|
| `cleanup_prev` | Delete all leftover parquet temp files from the previous run |
| `clean_data` | Read CSV, strip whitespace, deduplicate, save to parquet temp |
| `insert_db` | Read parquet, insert into MySQL (`data` and `data_reject`) |
| `export_files` | Read parquet, export reject CSV + JSON to `target` folder |

### Why parquet for temp files?

| Method | 40k rows | Notes |
|---|---|---|
| XCom (JSON) | ~25–35 MB | Stored in Airflow DB — not safe |
| CSV temp | ~8–12 MB | Data types need re-parsing |
| Parquet temp | ~2–5 MB | Compressed, data types preserved |

### XCom usage

| Task | Push | Pull |
|---|---|---|
| `clean_data` | `clean_path`, `reject_path`, `clean_rows`, `reject_rows` | — |
| `insert_db` | — | `clean_path`, `reject_path` from `clean_data` |
| `export_files` | `reject_csv`, `json_path` | `clean_path`, `reject_path` from `clean_data` |

---

## DAG Configuration

| Parameter | Value |
|---|---|
| `schedule_interval` | `0 2 * * *` (every day at 02:00 UTC) |
| `catchup` | `False` |
| `max_active_runs` | `1` |
| `retries` | `1` |
| `retry_delay` | `5 minutes` |

---

## Setup & Running

### 1. Preparation

Make sure `source/scrap.csv` exists before running the pipeline.

```bash
touch .env
```

Create a `.env` file in the root project folder, then fill in the following:

```env
DB_AUTH=mysql+pymysql
DB_USER=user
DB_PASSWORD=user1234
DB_HOST=mysql
DB_PORT=3306
DB_NAME=etl_data
```

### 2. First run

```bash
docker compose up --build -d
```

### 3. Subsequent runs (no rebuild needed)

```bash
docker compose up -d
```

### 4. Check container status

```bash
docker compose ps
```

### 5. Check logs

```bash
docker compose logs -f airflow-init
docker compose logs -f airflow-scheduler
docker compose logs -f airflow-webserver
```

### 6. Access Airflow UI

```
URL      : http://localhost:8080
Username : airflow
Password : airflow
```

---

## Checking Results

### MySQL database

```bash
docker compose exec mysql mysql -u user -puser1234 etl_data
```

```sql
SELECT COUNT(*) FROM data;
SELECT COUNT(*) FROM data_reject;
SELECT * FROM data LIMIT 5;
```

### Exported files

Since the `target` folder is mounted to the container, exported files are directly accessible from local:

```bash
ls -lh target/
cat target/data_*.json
cat target/data_reject_*.csv
```

---

## Reset

Delete all data and volumes (including MySQL and Postgres):

```bash
docker compose down -v
docker compose up --build -d
```

---

## MySQL Schema

### Table `data`

| Column | Type | Notes |
|---|---|---|
| `ids` | `VARCHAR(255)` | Primary key |
| `dates` | `DATE` | Index (`idx_dates`) |
| `names` | `VARCHAR(255)` | Index (`idx_names`) |
| `monthly_listeners` | `BIGINT` | |
| `popularity` | `INT` | |
| `followers` | `BIGINT` | |
| `genres` | `JSON` | |
| `first_release` | `VARCHAR(4)` | Year |
| `last_release` | `VARCHAR(4)` | Year |
| `num_releases` | `INT` | |
| `num_tracks` | `INT` | |
| `playlists_found` | `TEXT` | |
| `feat_track_ids` | `JSON` | |

### Table `data_reject`

Same schema as `data` without primary key and indexes — stores duplicate records and records with empty `ids`.

| Column | Type |
|---|---|
| `ids` | `VARCHAR(255)` |
| `dates` | `DATE` |
| `names` | `VARCHAR(255)` |
| `monthly_listeners` | `BIGINT` |
| `popularity` | `INT` |
| `followers` | `BIGINT` |
| `genres` | `JSON` |
| `first_release` | `VARCHAR(4)` |
| `last_release` | `VARCHAR(4)` |
| `num_releases` | `INT` |
| `num_tracks` | `INT` |
| `playlists_found` | `TEXT` |
| `feat_track_ids` | `JSON` |

---

## Requirements

```
apache-airflow==2.9.1
pymysql
pandas
pyarrow
python-dotenv
sqlalchemy
```