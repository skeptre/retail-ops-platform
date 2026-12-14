# Real data, daily schedule, Azure: task list

The goal is to move this pipeline from synthetic Faker data on a laptop to **real retail data**
that loads **every day on a GitHub Actions schedule** into **Azure** (Blob Storage + PostgreSQL).

This file is a task list, not a solution. Every task says what to build, which files it touches,
how you know it's done, and what's happening under the hood. You write the code.

---

## Definition of done

- [ ] The synthetic generators are gone. Data comes from **UCI Online Retail II** (a real UK online retailer, about 1.07M invoice lines, Dec 2009 to Dec 2011, CC BY 4.0).
- [ ] Raw daily files live in **Azure Blob Storage**, and bronze/silver/gold live in **Azure Database for PostgreSQL**.
- [ ] A **scheduled GitHub Actions workflow** loads each new business day, catches up after missed runs, and fails loudly when the quality gate trips.
- [ ] Re-running a day changes nothing (idempotent).
- [ ] The README shows real numbers: rows loaded, quarantine rate, run history and load speed.

---

## Target architecture

```mermaid
flowchart LR
    UCI[/"UCI Online Retail II<br/>xlsx, 2 sheets"/] -->|"one-time extract<br/>(your laptop)"| PQ[/"Parquet, one folder per day<br/>date=YYYY-MM-DD"/]
    PQ -->|"one-time upload"| BLOB[("Azure Blob Storage<br/>container: landing")]

    subgraph GHA ["GitHub Actions: daily cron + manual run"]
        CLOCK["Replay clock<br/>business date = today minus 6209 days"]
        FLOW["Prefect flow<br/>ingest, silver, gold, validate"]
        CLOCK --> FLOW
    end

    BLOB -->|"read the days not loaded yet"| FLOW
    FLOW -->|"bronze, silver, gold<br/>+ watermark + pipeline_runs"| PG[("Azure Database for PostgreSQL<br/>Flexible Server B1MS")]
    PG --> API["FastAPI<br/>(local first, cloud as a stretch goal)"]
```

### How one scheduled run decides what to load

```mermaid
sequenceDiagram
    participant GH as GitHub cron
    participant F as Prefect flow
    participant PG as Postgres
    participant B as Blob
    GH->>F: start (run date 2027-03-10)
    F->>F: business date = 2010-03-10
    F->>PG: read watermark (last loaded = 2010-03-07)
    loop each day 03-08, 03-09, 03-10
        F->>B: download date=... partition (may be empty)
        F->>PG: load bronze, silver, gold for that day only (one transaction)
        F->>PG: move watermark forward
    end
    F->>PG: quality gate for this batch
    F->>PG: write pipeline_runs row
```

GitHub can **delay, drop or switch off** scheduled runs. In public repos, schedules are disabled after
60 days with no repo activity. That's why each run loads **everything between the watermark and
today's business date**, not just "today". A missed run is caught up by the next one.

---

## Decisions already made

| Decision | Choice | Why |
|---|---|---|
| Dataset | UCI Online Retail II | Real transactions, retail-shaped, messy in useful ways (cancellations, missing customers) |
| Cloud | Azure Blob + Azure Database for PostgreSQL Flexible Server | Keeps your Postgres SQL. Blob is the landing zone. Azure appears in a lot of UK data job ads |
| Freshness | Replay the history at the rate of one business day per real day | The dataset is static, so a replay clock makes "daily load" honest and testable |
| Replay offset | **6209 days** (business date = run date − 6209 days) | 6209 = 887 weeks exactly, so **weekdays line up**. 8 Dec 2026 maps to 8 Dec 2009, and the replay ends on 8 Dec 2028 (the last data day, 9 Dec 2011). Make it an env var |
| Inventory | Dropped (the dataset has no stock levels) and replaced with a **returns** gold table | Use what the data really has instead of faking it |

## Decisions left for you (write each one down in the README or an ADR)

1. The silver primary key for an invoice line (there's no line number in the source).
2. Which rows count as **bad data** (quarantine) and which are **real business events** (keep and flag).
3. How to keep a re-run idempotent: delete-then-insert by batch date, or a unique key + `ON CONFLICT`.
4. Which product description wins when one `StockCode` has several descriptions.
5. The cron time (UTC).

---

## Phase 0: Profile the real data (local, no cloud yet)

- [ ] **0.1 Get the file.** Download `online_retail_II.xlsx` from the UCI page. Keep it in `data/raw/` and confirm `.gitignore` stops it being committed (43.5 MB, and the licence asks for credit rather than redistribution through your repo).
- [ ] **0.2 Profile it.** Use a notebook or `scripts/profile_online_retail.py` with pandas, reading every column as `str`. Answer these with numbers:
  - What are the **real header names**? The UCI web page and the file don't use exactly the same names. Trust the file.
  - How many rows are on each sheet? Do the two sheets overlap?
  - What share of rows have no `Customer ID`?
  - What share are **cancellations** (Invoice starts with `C`)? Are there negative quantities that *aren't* cancellations?
  - Are there zero or negative prices? Which `StockCode`s aren't products (look for postage, manual adjustments, fees)?
  - How many exact duplicate lines are there?
  - Which calendar days have **zero rows**? (Your pipeline must handle empty days.)
- [ ] **0.3 Write `docs/data-profile.md`** with those numbers. They become your README stats, CV bullet and LinkedIn post.

**Under the hood:** Excel stores numbers as floats, so `Customer ID` can come back as `"12346.0"`, and `StockCode` mixes digits and letters. Reading everything as text first (like your bronze layer already does) avoids silent type damage.

**Think about:** your current rules would quarantine every cancellation (`quantity > 0`). If cancellations are 2% of rows and missing customers are much more than that, would your 10% quarantine gate abort every run? Which of those rows are actually wrong?

---

## Phase 1: Remodel for the real grain

- [ ] **1.1 Choose the grain.** One row = one **invoice line**. An invoice has many lines, so `transaction_id UUID PRIMARY KEY` no longer fits. Decide your key (decision 1). Hint: you can assign a `line_no` in source order during the extract, which makes `(invoice, line_no)` stable on every re-run.
- [ ] **1.2 Map the dimensions.**
  - `stores` becomes `markets` (one per `Country`).
  - Add `products` (from `StockCode` + `Description`; decision 4).
  - Customers stay as a nullable column for now (null = guest).
- [ ] **1.3 Rewrite `docker/postgres/init.sql`.**
  - `bronze.raw_order_lines`: all `TEXT` + metadata, plus `_batch_date DATE` (which business day this row belongs to).
  - `silver.order_lines` (with `is_cancellation BOOLEAN`, `line_amount`), `silver.markets`, `silver.products`.
  - `gold.daily_market_sales` (replaces `daily_store_sales`) and `gold.product_returns` (replaces `inventory_health`: return quantity and return rate per product per day/week).
  - `bronze.pipeline_state` (or `load_watermark`): one row holding `last_loaded_date`.
  - Keep `bronze.pipeline_runs`, and add `business_date_from` and `business_date_to` columns.
- [ ] **1.4 Remove what no longer exists.** Delete `src/generate/`, the inventory loader/transforms and `routers/inventory.py`, and `faker` from `requirements.txt`. Add `routers/returns.py`. Update `scripts/seed_and_run.ps1`.
- [ ] **1.5 Rewrite the rules** in `silver_*.py` and `validate/quality_checks.py` (decision 2):
  - Cancellations go to silver, flagged, **not** quarantined.
  - The quarantine rate is measured **per batch**, not across the whole of bronze (the current check gets diluted as history grows).
  - Add a sanity check, e.g. the daily return rate stays below a threshold you pick from the profile.
  - `all_stores_have_sales` doesn't make sense any more (small countries have empty days). Replace or drop it.
- [ ] **1.6 Tests.** Replace the fixtures in `tests/conftest.py` with rows shaped like the real file: a cancellation, a missing customer, a `"12346.0"` customer ID, a postage line and a duplicate.

**Done when:** `pytest` is green, and a local run on a single day (from Phase 2) gives sensible gold numbers.

---

## Phase 2: Extract once, replay daily (still local Docker)

- [ ] **2.1 One-time extract** in `scripts/extract_online_retail.py`: read both sheets, concatenate, drop the overlap, add `line_no`, and write **Parquet partitioned by day**: `data/landing/online_retail/date=YYYY-MM-DD/part.parquet`.
  - Why Parquet: it keeps types, compresses well and is columnar, and `pyarrow` is already in `requirements.txt`. Reading the xlsx takes minutes and Parquet takes seconds, so do the slow part once.
  - Decide what to write for a day with no rows (an empty file, or no folder plus "missing = empty").
- [ ] **2.2 Replay clock** in `src/replay/clock.py`: business date = run date − `REPLAY_OFFSET_DAYS`. Write unit tests: 2026-12-08 should give 2009-12-08, and both should be Tuesdays.
- [ ] **2.3 Watermark + catch-up.** The flow reads `last_loaded_date` and loads every day in `(last_loaded_date, business_date]`, one day at a time, moving the watermark forward after each day. Empty days move it forward too. Add a CLI flag such as `--until YYYY-MM-DD` for the first big backfill and for manual runs.
- [ ] **2.4 Idempotency (decision 3).** Loading a day = one database transaction: either all of bronze, silver, gold and the watermark change, or none of them do. **Test:** load the same day twice, and every row count stays the same.
- [ ] **2.5 Make the transforms incremental.**
  - Silver reads only bronze rows where `_batch_date` = the day being loaded.
  - Gold recomputes only the affected dates.
  - Fix `QUARANTINE_SQL`: `_id NOT IN (SELECT ... FROM silver)` over the whole table gets slow at a million rows. Scope it to the batch, or use `NOT EXISTS`.
- [ ] **2.6 Faster bulk loads.** `DataFrame.to_sql` with default settings sends small inserts, and that's painful over the internet to Azure. Compare `method="multi"` + `chunksize` with Postgres `COPY` (`psycopg2`'s `copy_expert`). **Measure rows/second for each** and keep the numbers. That's a CV line.

**Under the hood:** the watermark is the pipeline's memory. Without it, each run would have to guess what's already loaded. With it, a run is just "close the gap", which also makes backfills, retries and missed cron runs the same operation.

**Done when:** `--until 2010-01-31` against local Docker loads about two months, a second identical run loads 0 new rows, and `pipeline_runs` shows both.

---

## Phase 3: Azure (you create the resources; never commit keys)

- [ ] **3.1 Account + guardrails.** Create a free Azure account. Add a **budget alert** in Cost Management (e.g. £5) *before* creating anything. Create one resource group, e.g. `rg-retail-ops`, in **UK South**. Note: free-tier services stay free for 12 months only, and anything still running after that is billed.
- [ ] **3.2 Storage account** (StorageV2, LRS, Hot) with a container called `landing`. Upload your Parquet folders once (`az storage blob upload-batch`). Keep the same `date=YYYY-MM-DD/` layout.
- [ ] **3.3 Azure Database for PostgreSQL – Flexible Server:** Burstable **B1MS** (the free-account size), PostgreSQL 16, public access. Let only your own IP through the firewall at first. Create the `retail_ops` database and run `init.sql`. Azure requires TLS, so your connection URL needs `sslmode=require`.
- [ ] **3.4 Storage adapter** in `src/storage/`: one interface, "give me the rows for date X", with two implementations: a local folder and Azure Blob. Pick between them with an env var (e.g. `LANDING_MODE=local|azure`). Use `azure-identity` (`DefaultAzureCredential`) + `azure-storage-blob`, so the same code authenticates through `az login` on your laptop and OIDC in GitHub Actions. Update `.env.example` (names only, no values).
- [ ] **3.5 First backfill from your laptop** to Azure, up to today's business date. Record how long it took and how many rows it loaded.

**Under the hood:** `DefaultAzureCredential` tries a list of login methods in order (environment variables, managed identity, Azure CLI…) and uses the first that works. That's why the code doesn't need to know *where* it's running.

**Done when:** the FastAPI app running locally against the Azure database returns real numbers in `/docs`.

---

## Phase 4: Schedule it on GitHub Actions

- [ ] **4.1 Passwordless login (OIDC).** In Microsoft Entra ID, create an app registration with a **federated credential** for `skeptre/retail-ops-platform` (branch `master`). No client secret gets stored anywhere: GitHub proves who it is with a short-lived token.
  - Give it the **least** access it needs: *Storage Blob Data Reader* on the storage account, plus permission to edit firewall rules on the Postgres server only.
- [ ] **4.2 Repo settings.** Secrets: `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID`, `DATABASE_URL`. Variables (not secret): resource group, server name, storage account, `REPLAY_OFFSET_DAYS`.
- [ ] **4.3 `.github/workflows/daily-pipeline.yml`.**
  - Triggers: `schedule` (cron is **UTC**; pick a minute that isn't `:00`, which is the busiest time) + `workflow_dispatch` with an optional `until` input.
  - `permissions: id-token: write, contents: read` (OIDC needs the first one).
  - `concurrency` so two runs never overlap.
  - Steps: checkout → set up Python with pip cache → install → `azure/login` → **add a firewall rule for this runner's IP** → run the flow → **remove the rule in a step that always runs** (`if: always()`) → upload the quarantine files and logs as an artifact.
- [ ] **4.4 Make failure visible.** A failed quality gate should exit non-zero so the job goes red and GitHub emails you. Add the workflow's status badge to the README.
- [ ] **4.5 Keep CI separate.** `ci.yml` stays lint + tests on push. Optional: add a Postgres **service container** to CI and turn your "run the same day twice" idempotency test into a real integration test.

**Under the hood:** GitHub-hosted runners get a different public IP every run, so a fixed firewall rule can't work. Opening the door for this one IP and closing it in an `always()` step is narrower than "allow all of Azure". Think about what happens if the job is cancelled halfway, and how you'd clean up a rule that gets left behind.

**Done when:** three scheduled runs in a row are green, `pipeline_runs` shows each one, and a manual run with nothing new loads 0 rows.

---

## Phase 5: Show it off

- [ ] **5.1 README:** new architecture diagram, data credit (UCI Online Retail II, CC BY 4.0), daily-workflow badge, the numbers from Phase 0, 2.6 and 3.5, and "run locally" vs "run in Azure" sections.
- [ ] **5.2 Screenshots:** Actions run history, the Blob container layout, the Postgres server in the portal, and a `pipeline_runs` query.
- [ ] **5.3 Costs + teardown:** how to stop the server, how to delete the resource group, and the 12-month free-tier date.
- [ ] **5.4 Spread the word:** update the case study on aliskeps.com, your CV bullet and a LinkedIn post.

---

## Stretch goals (only after Phase 5)

- Deploy the FastAPI app to Azure Container Apps.
- Use Entra ID token login for Postgres instead of a password in `DATABASE_URL`.
- Define the Azure resources as code (Bicep or Terraform) so the whole thing can be rebuilt in one command.
- Move the SQL transforms to dbt.
- Add a customer-level gold table (RFM: recency, frequency, monetary).

## Pitfalls to watch for

- `InvoiceDate` has no timezone (it's UK local time). Decide how you store it and write that down.
- Never commit the xlsx, the Parquet files, `.env` or any connection string.
- B1MS has 1 vCore and 2 GB RAM, so load in chunks rather than one giant transaction for the backfill.
- Scheduled runs only fire from the workflow file on the default branch (`master`).
- In a public repo, schedules switch off after 60 days without commits, issues or PRs. A successful scheduled run doesn't count as activity.
