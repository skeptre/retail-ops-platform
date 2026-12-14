# Retail & Operations Intelligence Platform

[![CI](https://github.com/skeptre/retail-ops-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/skeptre/retail-ops-platform/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.11+-blue)](https://python.org)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-blue)](https://postgresql.org)
[![Prefect](https://img.shields.io/badge/Prefect-3.x-blue)](https://prefect.io)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115-green)](https://fastapi.tiangolo.com)

An ELT data platform for an online retailer, built on real transaction data.
It downloads the
[UCI Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii)
dataset (about 1.07 million invoice lines from a UK gift-ware retailer,
December 2009 to December 2011) and loads it through bronze, silver and gold
layers in PostgreSQL, with a quality gate that rolls back a bad load.

**Status:** runs locally with Docker today. The weekly run in Azure (Blob
Storage and Azure Database for PostgreSQL, scheduled by GitHub Actions) is
built and documented below, but not switched on yet. Until it is, the weekly
workflow skips itself.

---

## Architecture

```mermaid
flowchart LR
    UCI[/"UCI Online Retail II<br/>xlsx, 2 sheets"/]

    subgraph GHA ["GitHub Actions: Mondays 05:17 UTC + manual run"]
        EX["Extract<br/>download, hash, parse"]
        LD["Load + transform + validate<br/>one database transaction"]
        EX --> LD
    end

    subgraph BLOB ["Azure Blob Storage: datalake"]
        RAW[("raw/<br/>xlsx as downloaded")]
        LAND[("landing/<br/>Parquet")]
    end

    subgraph PG ["Azure Database for PostgreSQL"]
        B[("bronze<br/>raw_order_lines<br/>pipeline_runs")]
        S[("silver<br/>order_lines<br/>markets, products")]
        G[("gold<br/>daily_market_sales<br/>product_returns")]
        B --> S --> G
    end

    UCI -->|"HTTPS"| EX
    EX -->|"stored by sha256"| RAW
    EX --> LAND
    LD -->|"COPY"| B
    G --> API["FastAPI"]

    classDef src fill:#f8fafc,stroke:#64748b,color:#0f172a
    classDef run fill:#dbeafe,stroke:#2563eb,color:#1e3a8a
    classDef blob fill:#fef3c7,stroke:#d97706,color:#78350f
    classDef db fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef api fill:#ede9fe,stroke:#7c3aed,color:#3b0764
    class UCI src
    class EX,LD run
    class RAW,LAND blob
    class B,S,G db
    class API api
```

### What one run does

```mermaid
sequenceDiagram
    participant GH as GitHub Actions
    participant AZ as Azure (OIDC)
    participant BL as Blob Storage
    participant PG as PostgreSQL

    GH->>AZ: sign in with a short-lived token (no stored secret)
    GH->>PG: open the firewall for this runner's IP
    GH->>GH: download the workbook, compute its sha256
    GH->>BL: archive the xlsx and the Parquet copy (skipped if that hash is already there)
    rect rgb(240, 253, 244)
        note over GH,PG: one transaction
        GH->>PG: clear bronze, silver, gold
        GH->>PG: COPY 1.07M lines into bronze
        GH->>PG: build silver, then gold
        GH->>PG: run the quality gate
    end
    alt every error check passes
        GH->>PG: COMMIT, the new load becomes visible
    else a check fails
        GH->>PG: ROLLBACK, last week's data stays, the job goes red
    end
    GH->>PG: record the run in bronze.pipeline_runs
    GH->>PG: close the firewall (always, even after a failure)
```

---

## Quick Start (local)

**Prerequisites:** Docker Desktop, Python 3.11, Git

```powershell
# 1. Clone
git clone https://github.com/skeptre/retail-ops-platform.git
cd retail-ops-platform

# 2. Create virtual environment
python -m venv .venv
.venv\Scripts\activate        # Windows
source .venv/bin/activate     # Mac/Linux

# 3. Install dependencies
pip install -r requirements.txt

# 4. Configure environment
copy .env.example .env        # Windows
cp .env.example .env          # Mac/Linux
# Set DATABASE_URL to postgresql://retail:retail123@localhost:5432/retail_ops

# 5. Start PostgreSQL, download the dataset and load it
.\scripts\seed_and_run.ps1    # Windows

# Mac/Linux, or step by step
docker compose -f docker/docker-compose.yml up -d
python -m src.orchestrate.pipeline_flow

# 6. Start the API (in a new terminal with venv activated)
uvicorn src.api.main:app --reload

# 7. Open interactive docs
# http://localhost:8000/docs
```

The first run downloads a 43.5 MB workbook and parses it, which takes a few
minutes. Later runs reuse the Parquet copy in `data/landing/` and take well
under a minute. To use a file you already downloaded:
`python -m src.orchestrate.pipeline_flow --source-file path\to\online_retail_II.xlsx`

If you ran an earlier version of this project, reset the old Docker volume
first: `docker compose -f docker/docker-compose.yml down -v`.

## Run it in Azure

One script creates the storage account, the PostgreSQL server, the identity
GitHub Actions signs in as, and the GitHub secrets:

```powershell
az login
.\infra\deploy.ps1 -BudgetEmail you@example.com
```

Step-by-step instructions, costs and teardown are in
[docs/AZURE_SETUP.md](docs/AZURE_SETUP.md).

---

## Design Decisions

### ELT over ETL

Data is loaded into PostgreSQL as raw TEXT first (bronze), then typed and
transformed in-database using SQL. Raw data is always preserved and
transformations are replayable. If transformation logic changes, you re-run
the SQL against the same bronze data. ETL would transform before loading:
simpler, but you lose the audit trail.

### Medallion Architecture (Bronze / Silver / Gold)

- **Bronze**: `raw_order_lines`, every source column as TEXT. A load never
  fails because of a type mismatch.
- **Silver**: `order_lines` (typed, classified, one row per invoice line),
  `markets` (one per country) and `products` (one per stock code).
- **Gold**: `daily_market_sales` and `product_returns`, pre-aggregated for the API.

### The grain: one row per invoice line

An invoice has many lines and the source has no line number, so there is no
natural key. `line_no` is the row's position in the file. The file is static,
so the same line gets the same number on every load, which gives
`silver.order_lines` a stable primary key.

### Bad data vs. real business events

Not everything unusual is an error. A cancellation has a negative quantity,
and quarantining it would hide every return.

| Row | Treatment |
| --- | --- |
| Invoice starts with `C` | Kept, `line_type = 'cancellation'` |
| Negative quantity without a `C` invoice, negative price, or a non-numeric invoice (stock write-offs, bad-debt entries) | Kept, `line_type = 'adjustment'`, excluded from gold |
| Stock code that is not five digits plus optional letters (`POST`, `M`, `D`, bank charges) | Kept, `is_product = FALSE`, excluded from gold |
| No customer id | Kept, `customer_id` is NULL (guest checkout) |
| Missing invoice, stock code or country; quantity or price that is not a number; zero quantity; unreadable or future date | **Quarantined**: flagged in bronze with a reason, never reaches silver |

### Full reload in one transaction

The dataset is a static two-year history, so each run replaces everything.
Clearing the tables, the bulk load, both transform layers and the quality
gate all happen in a single database transaction:

- **Idempotent**: running twice leaves exactly the same rows as running once.
- **Atomic**: API readers see last week's data until the new load commits.
  They never see a half-built gold table.
- **Safe to fail**: if an error-severity check fails, the transaction rolls
  back and the previous good load stays. A truncated download cannot replace
  good data.

The trade-off is that the API waits on a table lock for the few minutes the
load runs. An incremental design (a watermark plus one partition per business
day) would avoid that and is the natural next step if the source ever grows.

### Raw files stored by content hash

The workbook is archived in Blob Storage under `raw/online_retail_ii/sha256=<hash>/`
and its parsed Parquet copy under `landing/online_retail_ii/sha256=<hash>/`.
An unchanged source is stored once, not once a week, and the slow Excel
parse is skipped when the Parquet copy for that hash already exists. If the
UCI site is down, the run falls back to the newest archived copy.

### COPY for bulk loads

Bronze is loaded with PostgreSQL `COPY` in chunks of 200,000 rows instead of
`DataFrame.to_sql`. `to_sql` sends many small INSERT statements, which is
slow over the internet to a cloud database. `COPY` streams the rows in one
statement per chunk.

### Passwordless sign-in to Azure

GitHub Actions signs in with OIDC: Azure trusts a short-lived token that
GitHub issues for this repository's default branch, so there is no client
secret to store or rotate. The storage account has shared keys disabled, and
the pipeline identity holds two narrow roles: read/write blobs, and a custom
role that can only add and remove firewall rules on the database server.

### Firewall opened per run

GitHub-hosted runners get a different public IP on every run. The workflow
adds a firewall rule for its own IP, runs, and removes the rule in a step
that always executes. Rules left by a cancelled run are swept at the start
of the next one.

### Pipeline Run Metadata

Every run writes a record to `bronze.pipeline_runs`: start and finish time,
status, rows read, rows loaded, rows quarantined, load time, the source
file's sha256 and any error message. The run history is available at
`/api/v1/pipeline/runs` and on each workflow run's summary page.

### Gold Layer Caching

Gold tables are materialised tables, not views. The API queries gold directly
so responses are fast even with a million rows in silver. A view would
re-aggregate on every API request.

---

## Trade-offs and Known Limitations

| Limitation | Impact | Upgrade Path |
| --- | --- | --- |
| Static source, full weekly reload | No new data arrives; the load proves the pipeline, not freshness | Replay the history one business day per run with a watermark |
| Table lock during the load | API reads wait a few minutes once a week | Build into staging tables and swap, or load incrementally |
| Database password in `DATABASE_URL` | One long-lived secret in GitHub | Entra ID token sign-in for PostgreSQL |
| Public database endpoint behind a firewall | Reachable from allowed IPs only, but still on the internet | Private endpoint with a self-hosted runner |
| No API authentication | Endpoints are open | Add OAuth2/API key middleware |
| Product description picked by frequency | Renamed products show their most common name | Slowly changing dimension for products |
| PostgreSQL is not columnar | Slow analytics at 100M+ rows | Migrate to a columnar warehouse |

---

## Data Quality Checks

| Check | Type | Threshold |
| --- | --- | --- |
| Bronze row count at least the expected size | Error | ≥ 900,000 (`MIN_EXPECTED_ROWS`) |
| Silver order lines not empty | Error | ≥ 1 row |
| Every bronze row is in silver or quarantined | Error | 0 unaccounted |
| Quarantine rate within limit | Error | ≤ 5% (`MAX_QUARANTINE_PCT`) |
| Sale lines have a positive quantity | Error | 0 |
| No future-dated invoices | Error | 0 |
| Gold net revenue equals silver | Error | difference ≤ 0.01 |
| Cancellation rate within limit | Warning | ≤ 5% (`MAX_CANCELLATION_PCT`) |
| Gold product returns populated | Warning | ≥ 1 row |

Error-severity failures roll the load back, mark the run as `failed` and
turn the workflow red. Warning-severity failures are logged and the run
completes.

---

## API Reference

| Method | Endpoint | Description |
| --- | --- | --- |
| GET | `/health` | Platform health and last pipeline run status |
| GET | `/api/v1/sales/daily` | Daily sales by country, with `country`, `start_date`, `end_date` filters |
| GET | `/api/v1/sales/summary` | Revenue summary for the last 7d, 30d or 90d of data |
| GET | `/api/v1/returns/top` | Products with the highest return rate in a month |
| GET | `/api/v1/returns/monthly` | Units sold and returned per month |
| GET | `/api/v1/pipeline/runs` | Recent pipeline run history |

Interactive docs: `http://localhost:8000/docs`

---

## Project Structure

```text
retail-ops-platform/
├── .github/workflows/       # CI and the weekly pipeline
├── docker/                  # Docker Compose and the PostgreSQL schema
├── infra/                   # Bicep template, deploy and teardown scripts
├── src/
│   ├── source/              # Download and read the UCI workbook
│   ├── storage/             # Landing store: local folder or Azure Blob
│   ├── ingest/              # Extract (archive + Parquet) and bronze COPY
│   ├── transform/           # Silver and gold SQL
│   ├── validate/            # Quality gate
│   ├── orchestrate/         # Prefect flow
│   ├── api/                 # FastAPI app and routers
│   └── db/                  # Connection, schema migration, wait, run report
├── tests/                   # Pytest suite (50 tests)
└── docs/                    # Azure setup guide
```

---

## Testing

```bash
# Unit tests only
pytest tests/ -v

# Everything, including the integration tests against a real PostgreSQL
# (PowerShell: $env:TEST_DATABASE_URL = "...")
createdb retail_ops_test
TEST_DATABASE_URL=postgresql://retail:retail123@localhost:5432/retail_ops_test pytest tests/ -v
```

The integration tests load a small workbook shaped like the real file (a
cancellation, a guest checkout, postage, a duplicate line, a bad quantity,
the overlap between the two sheets) through the real pipeline and check the
numbers in every layer, that a second run changes nothing, and that a failed
quality gate leaves the previous load in place.

They **replace all pipeline data** in the database they connect to, so they
only read `TEST_DATABASE_URL` and are skipped without it. Never point it at a
database you care about. CI runs them against a PostgreSQL service container.

---

## Data

Chen, D. (2012). *Online Retail II* [Dataset]. UCI Machine Learning
Repository. <https://doi.org/10.24432/C5CG6D>. Licensed under CC BY 4.0.

The dataset is downloaded at run time and is not stored in this repository.

---

## Stack

| Component | Technology |
| --- | --- |
| Language | Python 3.11 |
| Database | PostgreSQL 16 (Azure Database for PostgreSQL Flexible Server) |
| Object storage | Azure Blob Storage |
| Orchestration | Prefect 3.x |
| Scheduling | GitHub Actions |
| Infrastructure as code | Bicep |
| API | FastAPI + Uvicorn |
| Data processing | Pandas, PyArrow, SQLAlchemy |
| Testing | Pytest |
| Containerisation | Docker + Docker Compose |
