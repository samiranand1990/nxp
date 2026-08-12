# PRD — Electricity Maps ETL Pipeline

## 1. Objective

Build a Python-based ETL pipeline that retrieves France (FR) electricity data from the Electricity Maps API and processes it through a **Bronze → Silver → Gold** architecture.

The solution should be:

- Easy to run locally
- Modular and maintainable
- Incremental where practical
- Easy for an analyst to query
- Ready to extend to an LLM/RAG application

---

## 2. Scope

### In Scope

1. Electricity Maps API ingestion
2. Electricity Flows data
3. Electricity Mix data
4. Bronze raw layer
5. Silver cleaned Delta tables
6. Gold analytics-ready data product
7. RAG/chatbot high-level architecture
8. README and sample outputs

### Out of Scope

- Production chatbot implementation
- LLM training
- Production frontend
- Complex orchestration platform
- Cloud deployment

---

# 3. Technology

Use:

- **Python**
- **Polars**
- **Delta-RS**
- **Parquet**
- **Delta Lake**

Polars + Delta-RS keeps the implementation lightweight while still demonstrating modern data engineering practices.

---

# 4. High-Level Architecture

```text
Electricity Maps API
        |
        v
   Bronze Layer
   Raw JSON
        |
        v
   Silver Layer
 Clean Delta Tables
        |
        v
    Gold Layer
 Analytics Tables
        |
        +-------------------+
        |                   |
        v                   v
    Analytics          RAG / LLM
                         |
                         v
                    Chat Interface
```

---

# 5. Bronze Layer

## Purpose

Store the API response exactly as received.

No transformation or business logic should happen here.

### Sources

Two API streams:

- Electricity Mix
- Electricity Flows

### Metadata

Each ingestion should contain:

- `ingestion_timestamp`
- `source_url`

### Partitioning

Use ingestion timestamp:

```text
bronze/
├── electricity_mix/
│   └── year=YYYY/month=MM/day=DD/
│
└── electricity_flows/
    └── year=YYYY/month=MM/day=DD/
```

### Rules

- Raw data must remain immutable.
- No schema enforcement.
- Failed API calls should not create incomplete Bronze records.

---

# 6. Silver Layer

## Purpose

Convert raw API responses into clean, structured datasets.

### Processing

1. Read Bronze data
2. Flatten nested JSON
3. Convert timestamps
4. Apply schema
5. Cast columns to correct data types
6. Remove duplicates
7. Write Delta + Parquet

### Partitioning

Use the **data timestamp**, not ingestion timestamp.

```text
silver/
├── electricity_mix/
│   └── year=YYYY/month=MM/day=DD/
│
└── electricity_flows/
    └── year=YYYY/month=MM/day=DD/
```

### Expected characteristics

Silver data should have:

- Flat columns
- Strong data types
- Consistent timestamps
- No duplicate records
- No nested JSON

---

# 7. Gold Layer

## Selected Data Product

Implement:

### Daily Relative Electricity Mix

This is the simplest business product and directly demonstrates aggregation.

The table should contain:

| Column | Description |
|---|---|
| `date` | Reference date |
| `zone` | Electricity zone |
| `energy_source` | Energy production source |
| `percentage` | Percentage contribution |
| `reference_timestamp` | Source/reference timestamp |

### Example

```text
date       zone  energy_source   percentage
2026-08-01 FR    nuclear         72.4
2026-08-01 FR    wind            10.2
2026-08-01 FR    solar            8.1
```

Store as:

- Delta Lake
- Parquet

Gold should have a simple, flat schema suitable for analytics and RAG retrieval.

---

# 8. Data Quality

Keep the checks simple.

### Bronze

- API response exists
- HTTP request succeeded
- Ingestion timestamp exists

### Silver

- Required columns exist
- Timestamp is valid
- No duplicate business records
- Numeric fields contain valid values

### Gold

- Percentage is between 0 and 100
- Date is valid
- Zone is present
- Energy source is present

Failed records should be logged clearly.

---

# 9. Incremental Processing

The pipeline should avoid processing the same data repeatedly.

Basic approach:

```text
API
 ↓
Check latest available timestamp
 ↓
Ingest new data
 ↓
Bronze
 ↓
Silver
 ↓
Gold
```

For the assignment, a simple timestamp-based incremental approach is sufficient.

No need to introduce Airflow, Kafka, Spark clusters, or other infrastructure unless required later.

---

# 10. Error Handling

API failures should be handled gracefully.

Minimum requirements:

- Request timeout
- HTTP error handling
- Retry for temporary failures
- Logging
- No partial Silver/Gold output when ingestion fails

Example:

```text
API request
   |
   +-- Success → process
   |
   +-- Temporary failure → retry
   |
   +-- Permanent failure → log and stop
```

---

# 11. Project Structure

```text
electricity-maps-etl/
│
├── src/
│   ├── ingestion/
│   │   ├── electricity_mix.py
│   │   └── electricity_flows.py
│   │
│   ├── silver/
│   │   ├── mix.py
│   │   └── flows.py
│   │
│   ├── gold/
│   │   └── daily_mix.py
│   │
│   ├── common/
│   │   ├── config.py
│   │   ├── logging.py
│   │   └── delta.py
│   │
│   └── pipeline.py
│
├── data/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── tests/
│
├── architecture/
│   └── architecture.md
│
├── .env.example
├── requirements.txt
├── README.md
└── pyproject.toml
```

---

# 12. Pipeline Execution

The complete pipeline should be executable with one command:

```bash
python -m src.pipeline
```

Flow:

```text
Fetch API
   ↓
Write Bronze
   ↓
Transform Silver
   ↓
Create Gold
```

Each layer should also be independently executable where practical.

---

# 13. RAG Architecture

The chatbot is a **design-only requirement**.

### Data Sources

Two types of information:

**Structured**

```text
Gold Delta/Parquet
```

**Unstructured**

```text
FAQs
Electricity Maps documentation
Domain documentation
```

### Architecture

```text
                    User
                     |
                     v
                Chat API
                     |
                     v
              Query Router
               /         \
              /           \
             v             v
       Gold Data       Vector DB
       Query Engine    Documentation
             \           /
              \         /
               v       v
              Context
                 |
                 v
                LLM
                 |
                 v
              Answer
```

### Important Design Decision

Do **not** put the entire Gold dataset into a vector database.

Structured questions such as:

> "What was France's nuclear production percentage yesterday?"

should query the Gold data directly.

Documentation questions such as:

> "What does the nuclear generation metric represent?"

can use vector search.

The LLM combines both when required.

---

# 14. RAG Response Flow

```text
User Question
      |
      v
Determine question type
      |
      +------ Structured ------> Gold Query
      |
      +------ Documentation ---> Vector Search
      |
      +------ Mixed -----------> Both
                                  |
                                  v
                               LLM
                                  |
                                  v
                           Grounded Answer
```

The chatbot should provide answers based on retrieved data rather than allowing the LLM to invent values.

---

# 15. README Requirements

README should contain:

1. Project overview
2. Architecture
3. Prerequisites
4. Environment setup
5. API key configuration
6. Installation
7. Running the pipeline
8. Bronze/Silver/Gold explanation
9. Silver schema
10. Gold schema
11. Sample output
12. RAG architecture
13. Design decisions

---

# 16. Optional Improvements

Only implement these if time permits:

- Unit tests
- Data quality checks
- API retry logic
- Incremental processing
- CI pipeline
- Cloud storage

Do not over-engineer the assignment.

---

# 17. Definition of Done

The assignment is complete when:

- [ ] Electricity Maps API can be called successfully
- [ ] Electricity Mix data is stored in Bronze
- [ ] Electricity Flows data is stored in Bronze
- [ ] Bronze is partitioned by ingestion date
- [ ] Silver data is flattened and typed
- [ ] Silver is stored as Delta + Parquet
- [ ] Silver is partitioned by data date
- [ ] Gold Daily Relative Electricity Mix is implemented
- [ ] Gold is stored as Delta + Parquet
- [ ] Basic data quality checks exist
- [ ] Pipeline runs end-to-end with one command
- [ ] Sample outputs are included
- [ ] README is complete
- [ ] RAG architecture document is included

## Main Principle

**Keep the pipeline simple, deterministic, and easy to explain.**

The goal is not to build a huge platform. The goal is to demonstrate strong fundamentals in data ingestion, medallion architecture, data modelling, incremental processing, and the practical use of LLM/RAG on top of structured data.