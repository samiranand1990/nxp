# Electricity Maps ETL Pipeline

A PySpark + Delta Lake ETL pipeline that ingests France (FR) electricity data from the
[Electricity Maps API](https://www.electricitymaps.com/) and processes it through a
**Bronze → Silver → Gold** medallion architecture.

See [`architecture/architecture.md`](architecture/architecture.md) for the high-level
Data-to-LLM/RAG chatbot solution architecture (application view + infrastructure view).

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
    Analytics          RAG / LLM chatbot (design only)
```

RAG/LLM chatbot architecture (design only, not implemented): [`architecture/architecture.md`](architecture/architecture.md)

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
run_gold(spark, config)                     # -> data/gold/daily_relative_mix, daily_net_imports, daily_net_exports
```

## Running tests

```bash
python -m pytest
```

Tests cover the pure transformation seams (local SparkSession, no network):
- `tests/test_bronze.py` — Bronze writer stores raw payload + metadata, partitioned by ingestion date
- `tests/test_silver_mix.py`, `tests/test_silver_flows.py` — Silver flattening, typing, deduplication
- `tests/test_gold_daily_mix.py` — Gold daily relative-mix aggregation
- `tests/test_quality.py`, `tests/test_state.py` — data quality checks, incremental-state persistence

## Layers

### Bronze — raw, immutable

- Two hourly streams via the Electricity Maps v4 **history** API: `electricity_mix` (`GET /v4/electricity-mix/history?zone=FR`) and `electricity_flows` (`GET /v4/electricity-flows/history?zone=FR`, imports/exports for all of FR's interconnected neighbors in a single call). Each call returns the last 24 hourly records (`response["history"]`), not just the latest snapshot.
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
| `energy_source` | string | production source, e.g. `nuclear`, `wind`, `solar`; nested storage sources (`hydro storage`, `battery storage`) are flattened to `<source>_charge` / `<source>_discharge` |
| `production_mw` | double | production in MW for that source |
| `source_url` | string | originating API URL (lineage) |
| `ingestion_timestamp` | timestamp | when Bronze ingested this record |
| `year`, `month`, `day` | int | partition columns derived from `datetime` |

Note: `mix.flows` (the zone's total import/export figures) is intentionally excluded — that's covered by the `electricity_flows` stream, per-neighbor, below.

**`silver/electricity_flows` schema**

| column | type | description |
|---|---|---|
| `zone1` | string | flow source zone (neighbor for imports, FR for exports) |
| `zone2` | string | flow destination zone (FR for imports, neighbor for exports) |
| `direction` | string | `import` (neighbor → FR) or `export` (FR → neighbor) |
| `datetime` | timestamp | data timestamp for this reading |
| `net_flow_mw` | double | flow in MW for that neighbor and direction |
| `source_url` | string | originating API URL (lineage) |
| `ingestion_timestamp` | timestamp | when Bronze ingested this record |
| `year`, `month`, `day` | int | partition columns derived from `datetime` |

### Gold — analytics-ready

**Data Product 1: Daily Relative Electricity Mix** (`gold/daily_relative_mix`)

| column | type | description |
|---|---|---|
| `date` | date | reference date |
| `zone` | string | electricity zone |
| `energy_source` | string | production source |
| `percentage` | double | % contribution of this source to that day's total production |
| `reference_timestamp` | timestamp | latest source timestamp aggregated into this row |

Partitioned by `date`. Percentages per `(date, zone)` sum to 100.

**Data Product 2: Daily Net Import/Export (MWh) for France** — two tables, both partitioned by `date`:

`gold/daily_net_imports` (source zone → France)

| column | type | description |
|---|---|---|
| `date` | date | reference date |
| `source_zone` | string | neighbor zone exporting into France |
| `destination_zone` | string | always `FR` |
| `net_mwh` | double | net MWh imported from `source_zone` that day |
| `reference_timestamp` | timestamp | latest source timestamp aggregated into this row |

`gold/daily_net_exports` (France → destination zone)

| column | type | description |
|---|---|---|
| `date` | date | reference date |
| `source_zone` | string | always `FR` |
| `destination_zone` | string | neighbor zone France is exporting to |
| `net_mwh` | double | net MWh exported to `destination_zone` that day |
| `reference_timestamp` | timestamp | latest source timestamp aggregated into this row |

`net_mwh` is computed by summing that day's hourly-average MW readings (each Silver row is one hour's average power) — a standard approximation of energy (MWh) from a series of hourly power (MW) readings.

## Sample outputs

See `sample_outputs/` for a real run's Bronze/Silver/Gold partitioned output (captured against the sandbox API).

## Bonus features implemented

- **API retry logic**: `ElectricityMapsClient` retries transient failures (429/500/502/503/504) with backoff (`src/ingestion/client.py`); permanent failures are logged and skipped without producing partial Bronze/Silver output.
- **Data quality checks**: `src/common/quality.py` validates Silver (required columns, non-null timestamps, non-negative production, no duplicate business keys) and Gold (required columns, non-null keys, percentage in `[0, 100]`); failures raise `DataQualityError` and are logged, per `tests/test_quality.py`. Note: these are ad-hoc validation checks, not formal **data contracts** — there's no schema registry or enforced producer/consumer contract (e.g. pandera, Great Expectations, or a versioned JSON Schema); the Silver `StructType` schemas (`src/silver/mix.py`, `src/silver/flows.py`) are the closest thing to a contract today, checked only implicitly by the transform code, not enforced at a boundary.
- **Incremental ingestion**: `src/common/state.py` persists a per-stream ingestion-timestamp watermark (`data/_state.json`). Each Silver run only reads Bronze records ingested since the last watermark (`read_bronze(..., since=...)`) and **upserts** them into the Delta table by business key (`src/common/delta.py::upsert_delta`) rather than reprocessing full history — verified by running the pipeline twice back-to-back (second run logs "No new ... Bronze records since last run" and merges without duplicating).
- **Unit tests**: `tests/` covers Bronze write, Silver mix/flows transforms (including a null-value regression found during a live smoke run), both Gold data products, data quality checks, and incremental-state persistence — 16 tests, all using a local SparkSession, no network calls.
- **CI pipeline**: `.github/workflows/ci.yml` runs the full pytest suite on every push/PR to `main`.
- **Cloud storage: not implemented.** `Config.data_root` is just a plain path string, and `write_delta`/`upsert_delta` (`src/common/delta.py`) pass it straight to Spark's `.save(path)`, so in principle an `s3a://...` path would be routed to Delta's S3A filesystem support — but that's incidental, not built or tested. Actually running against S3 would additionally need: the `hadoop-aws` + `aws-java-sdk-bundle` JARs added to the Spark session (`src/common/spark.py`), AWS credential configuration, and `write_bronze`/`read_bronze` (`src/ingestion/bronze.py`, `src/common/bronze_reader.py`) rewritten off plain `pathlib` onto an S3-aware client (e.g. `boto3`), since `pathlib` cannot address `s3a://` paths at all. None of this is done — left as a bonus item, not attempted for this submission.

## Design decisions & known limitations

- **PySpark + Delta Lake** (not Polars/Pandas) — chosen for this build to demonstrate Spark-native medallion pipelines and native Delta support.
- **Bronze reader is plain-file, not Spark**: Bronze intentionally has no schema, so it's read/written as flat JSON files rather than a Spark-managed table, per the assignment's "any format, no schema enforcement" requirement.
- **Null production values**: the live API returns `null` for some energy sources (e.g. `geothermal`, `unknown`, or one side of a storage charge/discharge pair) when a plant type isn't metered for a zone; Silver drops these rather than coercing to 0, to avoid misrepresenting "no data" as "zero production".
- **API version & endpoint**: uses the Electricity Maps **v4 `/history`** endpoints (not v3, not `/latest`) — the sandbox key used in development is only authorized for v4, and `/history` returns the last 24 hourly records per call (vs. a single current-hour snapshot from `/latest`), which better matches "ingest hourly data streams." `electricity_flows` returns all of FR's neighbor exchanges in a single call, so ingestion doesn't loop per-neighbor. Each pipeline run re-fetches the trailing 24h window; Silver's incremental watermark + merge-upsert (see below) makes re-ingesting overlapping hours a no-op rather than a duplicate.
- **Gold Data Products**: both are implemented — Data Product 1 (Daily Relative Electricity Mix) and Data Product 2 (Daily Net Import/Export), even though the assignment only requires one.
- **Incremental processing**: Bronze accumulates all historical raw files; Silver/Gold currently `overwrite` from the full Bronze/Silver history on each run (simplest correct approach for the assignment scope). A production version would track the last-processed ingestion timestamp and append only new partitions.
- **RAG/chatbot**: design-only, see `architecture/architecture.md` — no chatbot implementation.


## Exploring / visualizing Gold data (Jupyter)

```bash
source .venv/bin/activate   # if not already active
pip install -r requirements.txt   # picks up jupyterlab, pandas, matplotlib
jupyter lab notebooks/explore_gold.ipynb
```

This opens JupyterLab in your browser with the notebook loaded. Run the cells top to
bottom (Shift+Enter, or "Run All" from the Run menu). It:

- Reads each Gold Delta table (`daily_relative_mix`, `daily_net_imports`, `daily_net_exports`) via Spark and converts to pandas
- Runs a lightweight EDA pass per table (shape, dtypes, missing values, `describe()`, duplicate rows, top categorical values)
- Plots a distribution histogram and a bar chart per table (e.g. latest day's mix by energy source)
- Includes a sum-to-100 sanity check on the mix percentages

You need at least one pipeline run (`python -m src.pipeline`) first so `data/gold/` has
something to read. Add your own cells below the existing ones for further ad-hoc queries —
e.g. `mix.query("zone == 'FR'")`, `imports.groupby("source_zone")["net_mwh"].sum()`, etc.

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
