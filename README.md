# Retail & Operations Intelligence Platform

[![CI](https://github.com/skeptre/retail-ops-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/skeptre/retail-ops-platform/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.11+-blue)](https://python.org)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-blue)](https://postgresql.org)
[![Prefect](https://img.shields.io/badge/Prefect-3.x-blue)](https://prefect.io)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115-green)](https://fastapi.tiangolo.com)

A small data pipeline that replays two years of real retail history, one
business week per run, into PostgreSQL (bronze, silver and gold) and serves it
through an API. The data is the
[UCI Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii)
file: 1,044,848 invoice lines from a UK gift-ware shop, 1 December 2009 to
9 December 2011. The file is static, so nothing here is live. A clock turns it
into a weekly feed: the business date is today minus 835 weeks, and a run loads
the weeks that have ended before that date.

## What this repo shows

The other pipeline in this portfolio,
[gb-grid-pipeline](https://github.com/skeptre/gb-grid-pipeline), loads live
hourly electricity data with dbt on Azure. This one is about replayed history:

- **Incremental loading proven equal to a full reload.** A test and a check on
  the real file compare every row of silver and gold after a week-by-week
  replay and after one full reload. 0 rows differ.
- **Product name history.** Silver keeps each name a stock code has had, with
  the dates it was used.
- **A quality gate that rolls back.** Each week loads in one transaction. If a
  check fails, that week disappears and the weeks before it stay.
- **Safe to re-run.** "What happens when..." below covers a second run, a
  missed week, a bad file and a killed process, with the proof for each.

**Status.** It runs locally today, with PostgreSQL in Docker. The Azure files
(`infra/`, `docs/AZURE_SETUP.md`) and the weekly GitHub workflow come from
before the replay design. They are not switched on and are being reworked in a
separate pull request.

## Numbers from the real file

Measured on a 2-core machine with PostgreSQL 16 on the same machine.

| What | Result |
| --- | --- |
| Invoice lines | 1,044,848 in 106 business weeks. Two weeks are empty (28 Dec 2009, 27 Dec 2010) |
| First run, up to business date 20 Dec 2010 | 55 weeks, 540,816 lines, 61 s of loading |
| One later week | about 2.4 s |
| Full reload of all 106 weeks | about 30 s |
| Replay against full reload | 0 rows differ in silver and gold |
| Longest wait of an API call during a load | 0.03 s on a quiet machine (0.08 s with other work running) |
| Quarantined lines | 0 in the real file. The rules are exercised by the tests |
| Products with more than one name | 405 of 5,131 stock codes |

One real rename, from `silver.product_names`: stock code 16012 was
`FOOD/DRINK SPUNGE STICKERS` from 2009-12-01 to 2010-07-31, and is
`FOOD/DRINK SPONGE STICKERS` from 2010-08-01.

## Architecture

```mermaid
flowchart LR
    UCI[/"UCI Online Retail II<br/>xlsx, 2 sheets, static"/]

    subgraph RUN ["One run: python -m src.orchestrate.pipeline_flow"]
        CLOCK["Business date<br/>today minus 835 weeks"]
        EX["Extract<br/>hash, parse, check"]
        DUE["Weeks that have ended<br/>and are not loaded yet"]
        WK["Each week, one transaction<br/>bronze, silver, gold, gate"]
        CLOCK --> DUE
        EX --> DUE --> WK
    end

    subgraph DISK ["data/landing (local folder)"]
        RAW[("raw/<br/>xlsx, by sha256")]
        PQ[("landing/<br/>Parquet, by sha256")]
    end

    subgraph PG ["PostgreSQL 16"]
        B[("bronze<br/>raw_order_lines<br/>loaded_weeks, pipeline_runs")]
        S[("silver<br/>order_lines, product_names<br/>markets, products")]
        G[("gold<br/>daily_market_sales<br/>product_returns")]
        B --> S --> G
    end

    UCI -->|"first run or --full-reload"| EX
    EX --> RAW
    EX --> PQ
    WK -->|"COPY"| B
    G --> API["FastAPI"]
```

```mermaid
sequenceDiagram
    participant R as Pipeline run
    participant PG as PostgreSQL

    R->>PG: take the run lock (a second run is refused)
    R->>PG: read bronze.loaded_weeks, work out the weeks due
    loop each due week, oldest first
        rect rgb(240, 253, 244)
            note over R,PG: one transaction
            R->>PG: COPY the week's lines into bronze
            R->>PG: quarantine bad lines, type the rest into silver
            R->>PG: rebuild markets, products, product names
            R->>PG: rebuild gold for the week's days and months
            R->>PG: run the quality gate
            R->>PG: record the week in bronze.loaded_weeks
        end
        alt every error check passes
            PG-->>R: COMMIT, the week is visible to the API
        else a check fails
            PG-->>R: ROLLBACK, this week and later ones are not loaded
            R->>PG: record the run as failed
        end
    end
```

The run's `success` row is written inside the last week's transaction, so the
data and the record of it appear together.

## Quick start

**Prerequisites:** Python 3.11, Git, and PostgreSQL 16 (Docker Desktop with the
compose file here is the easy way; another PostgreSQL works if you set
`DATABASE_URL`).

```bash
git clone https://github.com/skeptre/retail-ops-platform.git
cd retail-ops-platform
python -m venv .venv
.venv\Scripts\activate         # Windows (PowerShell)
source .venv/bin/activate      # Mac and Linux
pip install -r requirements.txt
copy .env.example .env         # Windows
cp .env.example .env           # Mac and Linux (it points at the Docker database)
```

Windows, Docker and the first run in one step: `.\scripts\seed_and_run.ps1`.
Mac and Linux, or Windows step by step:

```bash
docker compose -f docker/docker-compose.yml up -d
python -m src.db.wait --timeout 120 --interval 3
python -m src.orchestrate.pipeline_flow
uvicorn src.api.main:app --reload      # then open http://localhost:8000/docs
```

The first run downloads the 43.5 MB file, parses it (the slow part, about a
minute on a 2-core machine) and loads every week that is due. Later runs read
the Parquet copy in `data/landing/` and download nothing. If you already have
the file, add `--source-file path/to/online_retail_II.xlsx` (`-SourceFile` in
the script).

### A four-week demo

The date decides which weeks have ended, so this gives the same result on any
day. Add `--source-file ...` to each command if you have the file.

```bash
# 1. weeks of 30 Nov, 7 Dec, 14 Dec and 21 Dec 2009: 4 weeks, 45,228 lines
python -m src.orchestrate.pipeline_flow --business-date 2009-12-28
# 2. same date again: nothing new, the run still succeeds
python -m src.orchestrate.pipeline_flow --business-date 2009-12-28
# 3. a later date catches up two weeks (28 Dec, which is empty, and 4 Jan)
python -m src.orchestrate.pipeline_flow --business-date 2010-01-11
# 4. what the last run did
python -m src.db.report
```

`/api/v1/pipeline/runs` and `/api/v1/sales/summary` now show the data.

To see a rollback, run this straight after step 3. It makes the gate fail on
purpose, so the week that was due is not loaded and the failed run names the
check. Run it again without the variable and it loads two weeks.

```bash
MAX_QUARANTINE_PCT=-1 python -m src.orchestrate.pipeline_flow --business-date 2010-01-25
# PowerShell: $env:MAX_QUARANTINE_PCT = "-1", and remove it afterwards
```

Products have one name this early. Renames start in August 2010: load up to
`--business-date 2010-09-01`, then call `/api/v1/products/16012/names`.

## How a run decides what to load

- **Business date** = today minus 835 weeks (16 years, same weekday). A run on
  15 December 2026 uses 14 December 2010.
- A week is over once its Sunday is before the business date. A run loads the
  weeks that are over and not in `bronze.loaded_weeks`, counting from what is
  loaded, not from "the next week".
- **First run:** every week that is over so far, one transaction each. After
  that, **one new week each Monday**, when the business date passes another
  Sunday. A run on any other day loads nothing new.
- **After the last week** (Monday 13 December 2027) runs succeed with the note
  `replay complete` and load nothing. An empty week is recorded as loaded.

| Option | What it does |
| --- | --- |
| none | Business date from the clock, load what is due |
| `--business-date YYYY-MM-DD` | Use this date instead of the clock. A date after 31 December 2011 is refused: use `--all-weeks` |
| `--all-weeks` | Every week of the file (not with `--business-date`) |
| `--full-reload` | Clear bronze, silver and gold and load every due week in one transaction. It refuses, before clearing anything, if no week is due. It is also the only normal run that looks for a new download, and the way out of data loaded by an older version |
| `--accept-new-source` | With `--full-reload` only: accept a file that differs from the loaded one |
| `--source-file PATH` | Use a local `.xlsx` instead of downloading. The archived copy of the loaded file, `raw/online_retail_ii/sha256=<hash>/online_retail_II.xlsx` under the landing folder, works too |
| `--source-url URL` | Another download address (or the `SOURCE_URL` variable) |

`python -m src.db.report` prints a summary of the latest run.

## What happens when...

| Situation | What happens | Shown by |
| --- | --- | --- |
| It runs twice with the same date | The second run loads nothing and succeeds with the note `nothing new to load`. A run that starts while another is working is refused (database advisory lock) | `test_replay_flow.py`, `test_flow.py`; demo step 2 |
| It misses weeks | The next run loads every week that is over, oldest first, one transaction each | `test_replay_run.py`, `test_replay_flow.py`; demo step 3 |
| The download is bad (a web page, a cut zip, the wrong archive) | The file is refused before anything is archived or loaded and the run is marked failed. Only the first run and `--full-reload` download, and a normal run whose archived copy has gone missing downloads once and carries on if the file has the loaded hash. With `--full-reload`, a failed download falls back to the archived copy of the loaded file. A download is stopped when its body has taken 600 seconds, even if bytes keep trickling in, at 200 MB, if it is compressed on the way, and if it is redirected from https to http (a server that trickles its headers is held only by the 60 s wait for each read). A workbook that unpacks to more than 1 GB (the real one is 317 MB) is not parsed | `test_source_check.py`, `test_download_limits.py`, `test_source.py` |
| The file is half there | A file with under 1,000,000 lines, or no lines in the file's first or last week, is refused before it is archived. A file cut in the middle cannot be opened: the run fails with `BadZipFile` and loads 0 lines (tried on the real file cut at 20 MB) | `test_source_check.py` |
| One row is bad | The line stays in bronze with a reason and never reaches silver. It counts towards that week's quarantine rate, and the gate fails the week if more than 5% of its lines are quarantined | `test_week_load.py`, `test_extreme_rows.py` |
| A week fails the gate | That week rolls back alone. Earlier weeks stay, later weeks are not loaded, the run is marked failed with the week and the check names, and the next run starts at that week again | `test_replay_run.py`, `test_replay_flow.py`; the rollback demo above |
| The process is killed during a load | PostgreSQL rolls back the open week. Weeks already committed stay. The lock goes with the connection, so the run shows as `interrupted` in the report and the API, and the next run carries on from the first unloaded week (killed with `kill -9` on the real file) | `test_flow.py`, `test_runs.py` |
| The source file changes | The run stops before loading: "not the one loaded". The new file, once it has passed the file check, is saved in the archive first; the database does not change. A new rules version stops it the same way. The way out is `--full-reload` (add `--accept-new-source` for a new file, or pass the archived workbook with `--source-file` to rebuild the loaded file under the new rules) | `test_replay_flow.py` |
| The database was filled by an older version | Two cases. The version just before the weekly replay (c4ff607) left rows but no loaded weeks: the run stops, changes nothing and says to run once with `--full-reload`. The first version of the project (made-up stores, inventory and transactions, for example eb82c5d) used other tables: the run loads normally and those tables stay, unused. To start clean, `docker compose -f docker/docker-compose.yml down -v` deletes the local database | `test_replay_flow.py` |
| A full reload is asked for a date before the first week ends | It refuses before clearing anything, so the data stays | `test_replay_flow.py` |
| The database is down | Down at the start: the run fails at once and nothing changes. Connection lost during a load: the load is retried once after 30 s, then the run fails. A run that cannot write its own failure stays `running` and is shown as `interrupted`. Errors show only their type and SQLSTATE, never the host or the password. The API answers 503 `Database unavailable` and `/health` answers 503 `unhealthy` | `test_flow.py`, `test_connection.py`, `test_api.py` |

## Design decisions

### ELT, three layers

Every source column lands in bronze as TEXT, so a load never fails on a type.
Silver types and classifies the lines in SQL (`order_lines`, `product_names`,
`markets`, `products`). Gold holds what the API serves (`daily_market_sales`,
`product_returns`). Bronze also keeps `loaded_weeks` (which weeks, from which
file, under which rules) and `pipeline_runs`. If a rule changes, silver and
gold can be rebuilt from bronze.

The source has no line number, so `line_no` is the row's position in the file.
The file is static, so a line gets the same number on every load, which gives
`silver.order_lines` a stable primary key.

### Bad data and real business events

| Row | Treatment |
| --- | --- |
| Invoice starts with `C`, negative quantity, price above 0 | Kept, `line_type = 'cancellation'` |
| Negative quantity without a `C`, negative price, a price of 0, or a non-numeric invoice (write-offs, bad-debt entries, free lines) | Kept, `line_type = 'adjustment'`, left out of gold |
| Stock code that is not five digits plus optional letters (`POST`, `M`, `D`, bank charges) | Kept, `is_product = FALSE`, left out of gold |
| No customer id | Kept, `customer_id` is NULL (guest checkout) |
| Any of the faults listed below | **Quarantined** with a reason, never reaches silver |

Quarantine reasons: missing invoice, missing stock code, missing line number,
missing country, invoice number or stock code or country too long, quantity
not a whole number, zero quantity, quantity out of range, price not a number,
price out of range, invoice date cannot be read, invoice date in the future,
invoice date outside its week, customer id not a number, customer id out of
range.

A line's week comes from its own date. A line with a date that cannot be read
joins the week of the line above it (the file is in date order), and SQL then
quarantines it because its date is not inside that week.

### Product name history

`silver.product_names` has one row per period. A product's name in a month is
the description on most of its sale lines that month (a tie goes to the first
name alphabetically). A new period starts in the first month whose name differs
from the previous month with a sale. Returns, free lines and write-offs cannot
rename a product. Gold `product_returns` uses the name valid in each month.

### Other choices

- **Files stored by content hash.** The workbook is kept under
  `raw/online_retail_ii/sha256=<hash>/` and its parsed copy under
  `landing/.../sha256=<hash>/rules=<n>/`. Nothing is archived before it has been
  parsed and checked. The rules number is in the key, so a parser fix never
  reuses an old Parquet file. A normal run reads the archived copy and
  downloads nothing.
- **COPY** loads bronze, one statement per 200,000 rows, not many INSERTs.
- **Gold is materialised.** A week rebuilds only its own days and the months it
  touches. Gold is cleared with DELETE, not TRUNCATE, so API readers keep
  seeing the old rows until the commit (`test_reload_visibility.py`).

## Trade-offs and limits

| Limit | Impact | Upgrade path |
| --- | --- | --- |
| Static source, replayed | Proves the loading logic, not freshness. No new data ever arrives | A real feed |
| Zero-price lines are not counted as sales | 6,024 lines with a price of 0 (mostly stock corrections and write-offs, a few free items) are adjustments. They carry no revenue, so counting them as sales would raise units sold and orders and pull down average order value. Units given away are in silver but not in gold | A gold table for free and written-off units |
| Name history is monthly | A rename is dated to the first day of the month where most sale lines use the new name (16012 above). The file has no rename date | Date it from the first line with the new name |
| Markets, products and product names are rebuilt from all of silver each week | A week costs a little more as history grows. Fine at 1 million lines, not at 100 million | Update only the codes seen that week |
| `silver.products` holds one description per code | The most used one. The history is in `product_names` | Point it at the current name |
| No API authentication, password in `DATABASE_URL` | Endpoints are open. The Docker password here is for local use only | API keys, a secret store |
| PostgreSQL is not columnar | Slow analytics at 100M+ rows | A columnar warehouse |
| Azure not switched on | `infra/` and the weekly workflow predate the replay design | The separate pull request |

## Data quality checks

The gate runs inside each week's transaction and looks only at the weeks being
loaded and the days and months they touch. Rate checks judge the worst week.

| Check | Type | Threshold |
| --- | --- | --- |
| Quarantine rate of each loaded week | Error | at most 5% (`MAX_QUARANTINE_PCT`) |
| Every bronze line is in silver or quarantined | Error | count equals the lines loaded |
| Gold daily sales match a fresh calculation from silver | Error | 0 rows differ |
| Gold product returns match a fresh calculation from silver | Error | 0 rows differ |
| Cancellation rate of each week | Warning | at most 5% (`MAX_CANCELLATION_PCT`) |

An error rolls the week back and marks the run `failed`. A warning is logged.

Before this, the whole file must pass a check: at least 1,000,000 lines, with
lines in its first and last week. The two sheets repeat some December 2010
invoices. Identical copies are dropped, and the load stops if copies differ.

## API reference

| Method | Endpoint | Description |
| --- | --- | --- |
| GET | `/health` | Database reachable, status of the last finished run |
| GET | `/api/v1/sales/daily` | Daily sales by country. Filters: `country`, `start_date`, `end_date`, `limit` |
| GET | `/api/v1/sales/summary` | Totals for the last 7d, 30d or 90d of loaded data (counted back from the latest loaded day, not from today) |
| GET | `/api/v1/returns/top` | Products with the highest return rate in a month |
| GET | `/api/v1/returns/monthly` | Units sold and returned per month |
| GET | `/api/v1/products/{stock_code}/names` | Every name the product has had, oldest first |
| GET | `/api/v1/pipeline/runs` | Recent runs: mode, business date, dates covered, note |

## Project structure

```text
retail-ops-platform/
├── .github/workflows/   # CI, and the weekly workflow (not switched on)
├── docker/              # Docker Compose and the PostgreSQL schema
├── infra/               # Bicep, deploy and teardown (not switched on)
├── scripts/             # seed_and_run.ps1 (Windows)
├── src/
│   ├── source/          # Download and read the UCI workbook
│   ├── storage/         # Archive: local folder (Azure Blob code exists, unused)
│   ├── ingest/          # Extract (archive + Parquet) and bronze COPY
│   ├── orchestrate/     # Prefect flow and command line (pipeline_flow.py), week loading (loading.py)
│   ├── transform/       # Silver and gold SQL, product names
│   ├── validate/        # Quality gate
│   ├── api/             # FastAPI app and routers
│   ├── weeks.py         # Which weeks exist, which are due, which week a line is in
│   └── db/              # Connection, migrations, run lock and run records, run report
├── tests/               # 316 tests
└── docs/                # Azure setup guide (not switched on)
```

## Testing

```bash
# PowerShell: $env:TEST_DATABASE_URL = "..."
docker compose -f docker/docker-compose.yml exec postgres createdb -U retail retail_ops_test
TEST_DATABASE_URL=postgresql://retail:retail123@localhost:5432/retail_ops_test python -m pytest tests -q
```

All 316 tests pass with the variable set; without it the database tests are skipped. A test that
connects to another machine fails, so a download is always served from 127.0.0.1 or faked.
Prefect's own test server runs as a separate process, which this check cannot see, so
`PREFECT_SERVER_ANALYTICS_ENABLED` is set to false in `tests/conftest.py` to stop it sending
usage statistics. The integration tests load small
workbooks shaped like the real file (a cancellation, a guest checkout, postage,
a duplicate line, a bad quantity, the sheet overlap) through the real pipeline.
They **replace all pipeline data** in the database they connect to, so they read
only `TEST_DATABASE_URL`. Never point it at a database you care about. CI runs
them against a PostgreSQL service container.

## Data

Chen, D. (2012). *Online Retail II* [Dataset]. UCI Machine Learning
Repository. <https://doi.org/10.24432/C5CG6D>. CC BY 4.0. The file is
downloaded at run time and is not stored in this repository.

Built with Python 3.11, PostgreSQL 16, Prefect 3, FastAPI, pandas, PyArrow,
SQLAlchemy, Pytest and Docker Compose.
