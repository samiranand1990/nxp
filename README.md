# Electricity Maps ETL Pipeline

A PySpark + Delta Lake ETL pipeline that ingests France (FR) electricity data from the
[Electricity Maps API](https://www.electricitymaps.com/) and processes it through a
**Bronze → Silver → Gold** medallion architecture.

## Architecture

```text
Electricity Maps API
        |
        v
   Bronze Layer (raw JSON, partitioned by ingestion date)
        |
        v
   Silver Layer (flattened, typed, deduplicated Delta tables)
        |
        v
   Gold Layer (Daily Relative Electricity Mix, Delta table)
        |
        +-------------------+
        |                   |
        v                   v
    Analytics          RAG / LLM chatbot (design only — see architecture/architecture.md)
```

## Prerequisites

- Python 3.11+
- Java 17 (required by Spark)
- An [Electricity Maps sandbox API key](https://help.electricitymaps.com/en/articles/13169368-using-a-sandbox-api-key)

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env
# edit .env and set ELECTRICITY_MAPS_API_KEY
```

## Running the pipeline

Run everything (Bronze → Silver → Gold) with one command:

```bash
python -m src.pipeline
```

Each layer is also independently callable:

```python
from src.common.config import Config
from src.common.spark import get_spark
from src.ingestion.client import ElectricityMapsClient
from src.ingestion.electricity_mix import ingest_electricity_mix
from src.ingestion.electricity_flows import ingest_electricity_flows
from src.silver.run import run_silver
from src.gold.run import run_gold

config = Config()
client = ElectricityMapsClient(config)
ingest_electricity_mix(client, config)      # -> data/bronze/electricity_mix
ingest_electricity_flows(client, config)    # -> data/bronze/electricity_flows

spark = get_spark()
run_silver(spark, config)                   # -> data/silver/electricity_mix, electricity_flows
run_gold(spark, config)                     # -> data/gold/daily_relative_mix
```

## Running tests

```bash
python -m pytest
```

Tests cover the three pure transformation seams (local SparkSession, no network):
- `tests/test_bronze.py` — Bronze writer stores raw payload + metadata, partitioned by ingestion date
- `tests/test_silver_mix.py`, `tests/test_silver_flows.py` — Silver flattening, typing, deduplication
- `tests/test_gold_daily_mix.py` — Gold daily relative-mix aggregation

## Layers

### Bronze — raw, immutable

- Two streams: `electricity_mix` (power breakdown) and `electricity_flows` (cross-border exchange with FR's neighbors: BE, DE, ES, GB, IT-NO, CH)
- Stores the exact raw API JSON, wrapped with `ingestion_timestamp` and `source_url`
- Partitioned by **ingestion date**: `bronze/<stream>/year=YYYY/month=MM/day=DD/`
- No schema enforcement; a failed API call is logged and skipped — it never writes a partial Bronze record

### Silver — clean, typed Delta tables

- Reads all Bronze JSON for a stream, flattens nested breakdowns into long-format rows, casts types, deduplicates
- Partitioned by **data timestamp**: `silver/<stream>/year=YYYY/month=MM/day=DD/`
- Stored as Delta Lake (+ Parquet, since Delta is Parquet under the hood)

**`silver/electricity_mix` schema**

| column | type | description |
|---|---|---|
| `zone` | string | electricity zone (e.g. `FR`) |
| `datetime` | timestamp | data timestamp for this reading |
| `energy_source` | string | production source, e.g. `nuclear`, `wind`, `solar` |
| `production_mw` | double | production in MW for that source |
| `source_url` | string | originating API URL (lineage) |
| `ingestion_timestamp` | timestamp | when Bronze ingested this record |
| `year`, `month`, `day` | int | partition columns derived from `datetime` |

**`silver/electricity_flows` schema**

| column | type | description |
|---|---|---|
| `zone1` | string | FR |
| `zone2` | string | neighbor zone |
| `datetime` | timestamp | data timestamp for this reading |
| `net_flow_mw` | double | net flow in MW between zone1 and zone2 |
| `source_url` | string | originating API URL (lineage) |
| `ingestion_timestamp` | timestamp | when Bronze ingested this record |
| `year`, `month`, `day` | int | partition columns derived from `datetime` |

### Gold — analytics-ready

**Data Product: Daily Relative Electricity Mix** (`gold/daily_relative_mix`)

| column | type | description |
|---|---|---|
| `date` | date | reference date |
| `zone` | string | electricity zone |
| `energy_source` | string | production source |
| `percentage` | double | % contribution of this source to that day's total production |
| `reference_timestamp` | timestamp | latest source timestamp aggregated into this row |

Partitioned by `date`. Percentages per `(date, zone)` sum to 100.

## Sample outputs

See `sample_outputs/` for a real run's Bronze/Silver/Gold partitioned output (captured against the sandbox API).

## Bonus features implemented

- **API retry logic**: `ElectricityMapsClient` retries transient failures (429/500/502/503/504) with backoff (`src/ingestion/client.py`); permanent failures are logged and skipped without producing partial Bronze/Silver output.
- **Data quality checks**: `src/common/quality.py` validates Silver (required columns, non-null timestamps, non-negative production, no duplicate business keys) and Gold (required columns, non-null keys, percentage in `[0, 100]`); failures raise `DataQualityError` and are logged, per `tests/test_quality.py`.
- **Incremental ingestion**: `src/common/state.py` persists a per-stream ingestion-timestamp watermark (`data/_state.json`). Each Silver run only reads Bronze records ingested since the last watermark (`read_bronze(..., since=...)`) and **upserts** them into the Delta table by business key (`src/common/delta.py::upsert_delta`) rather than reprocessing full history — verified by running the pipeline twice back-to-back (second run logs "No new ... Bronze records since last run" and merges without duplicating).
- **Unit tests**: `tests/` covers Bronze write, Silver mix/flows transforms (including a null-value regression found during a live smoke run), Gold aggregation, data quality checks, and incremental-state persistence — 12 tests, all using a local SparkSession, no network calls.
- **CI pipeline**: `.github/workflows/ci.yml` runs the full pytest suite on every push/PR to `main`.
- **Cloud storage**: `Config.data_root` can be set to an S3 URI (e.g. `s3a://bucket/prefix`) and Spark/Delta will resolve it via the URI scheme — see the docstring in `src/common/spark.py`. Not exercised against a real bucket for this submission (no AWS account provisioned), and note that `write_bronze` currently uses local `pathlib` I/O, so Bronze specifically stays local-only unless swapped for an S3-aware writer (e.g. `boto3`/`s3fs`); Silver/Gold Delta writes are S3-ready as-is.

## Design decisions & known limitations

- **PySpark + Delta Lake** (not Polars/Pandas) — chosen for this build to demonstrate Spark-native medallion pipelines and native Delta support.
- **Bronze reader is plain-file, not Spark**: Bronze intentionally has no schema, so it's read/written as flat JSON files rather than a Spark-managed table, per the assignment's "any format, no schema enforcement" requirement.
- **Null production values**: the live API returns `null` for some energy sources (e.g. `geothermal`, `unknown`) when a plant type isn't metered for a zone; Silver drops these rather than coercing to 0, to avoid misrepresenting "no data" as "zero production".
- **Electricity flows / exchange endpoint**: the sandbox API key used in development only authorizes the `power-breakdown` endpoint, not `exchange` — calls to `/exchange/latest` return `401 Unauthorized` even for the sandbox's own zones. The ingestion code handles this gracefully (logs and skips per-neighbor, does not crash the pipeline); with a key that has exchange access, `electricity_flows` ingestion and Silver transform work unchanged. A "Daily Net Import/Export" Gold table was left unimplemented as a result — Data Product 1 (Daily Relative Electricity Mix) was built instead, per the assignment's "choose at least one" requirement.
- **Incremental processing**: Bronze accumulates all historical raw files; Silver/Gold currently `overwrite` from the full Bronze/Silver history on each run (simplest correct approach for the assignment scope). A production version would track the last-processed ingestion timestamp and append only new partitions.
- **RAG/chatbot**: design-only, see `architecture/architecture.md` — no chatbot implementation, per assignment scope.

## Project structure

```text
src/
  ingestion/       # API client, Bronze writer, per-stream ingestion
  silver/          # Bronze -> Silver transforms
  gold/            # Silver -> Gold aggregations
  common/          # config, Spark session, Delta writer, logging, Bronze reader
  pipeline.py       # single-command orchestration
tests/              # pytest suite (Bronze/Silver/Gold seams)
architecture/        # RAG/LLM high-level architecture doc
sample_outputs/       # example Bronze/Silver/Gold output from a real run
```
