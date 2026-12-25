# ✈️ flightsDE

> ### 🛫 Four raw CSV files in — one clean, BI-ready **star schema** out.
> No manual rewrites. No full reloads. Just parameters, pipelines, and patterns.

**`Databricks`** · **`Unity Catalog`** · **`Delta Lake`** · **`PySpark`** · **`Auto Loader`** · **`Lakeflow Spark Declarative Pipelines`** · **`SCD-1`** · **`Serverless`**

---

## 🌍 The Scenario

> ✈️ An airline analytics team receives fresh operational files every day — **bookings**, **flights**, **passengers**, and **airports** — raw, inconsistent, and landing as CSVs in cloud storage.
>
> The mission: build a production-style lakehouse that **lands** the data safely (Bronze), **cleans and conforms** it (Silver), and serves a **star schema** (Gold) that analysts can query without ever touching raw files.

| 📦 Source File | 🧾 Grain | 🎯 Becomes |
| :--- | :--- | :--- |
| `bookings.csv` | one row per booking | `silver_bookings` → `fact_bookings` |
| `flights.csv` | one row per flight | `silver_flights` → `dim_flights` |
| `customers.csv` | one row per passenger | `silver_customers` → `dim_customers` |
| `airports.csv` | one row per airport | `silver_airports` → `dim_airports` |

---

## 🏗️ Architecture

```
   📁 RAW (CSVs)              🥉 BRONZE                    🥈 SILVER                         🥇 GOLD
 ┌────────────────┐      ┌──────────────────┐       ┌────────────────────────┐      ┌────────────────────────┐
 │  rawdata/      │      │  Auto Loader     │       │  Lakeflow SDP pipeline │      │  Parameterized         │
 │  ├─ bookings   │ ───▶ │  streaming       │ ───▶  │  ├─ AUTO CDC (SCD-1)  │ ───▶ │  notebooks            │
 │  ├─ flights    │      │  ingestion       │       │  ├─ cleaning rules     │      │  ├─ dim_* (SCD-1)     │
 │  ├─ customers  │      │  into Delta      │       │  └─ business view      │      │  └─ fact_* (MERGE)    │
 │  └─ airports   │      │  tables          │       └────────────────────────┘      └────────────────────────┘
 └────────────────┘      └──────────────────┘                workspace.silver.*              workspace.gold.*
   UC volume             checkpoints + schema                streaming tables               star schema
```

**Everything runs in Unity Catalog** — volumes hold the files, and every table from bronze to gold is governed, queryable, and lineage-tracked.

---

## 🥉 Bronze — The Landing Zone

Raw files land as Delta tables with **Auto Loader**, one ingestion notebook per source:

- 🌊 **Streaming ingestion** — `cloudFiles` format, loads the *directory*, not a single file
- 🧠 **Schema inference with a safety net** — malformed rows go to `_rescued_data` instead of breaking the pipeline
- 🗂️ **Three folders, three jobs**: `checkpoints/` (plural) remembers the schema, `checkpoint/` (singular) tracks stream progress, `data/` holds the Delta output
- 🔁 **One notebook, many sources** — a `src` widget + `srcParameters` notebook (with task values) drives it all from a For Each job, so adding a source means adding one entry to a list

---

## 🥈 Silver — Clean & Conform (The Declarative Way)

The whole silver layer is a **Lakeflow Spark Declarative Pipeline** (`DLT/dlt_pipeline.py`): you *declare* the tables and rules, and the engine manages incremental refresh, orchestration, and monitoring.

For each source, the same recipe:

```
@dp.temporary_view("trans_<src>")   ← readStream from bronze Delta + cleaning
        ↓
dp.create_streaming_table("silver_<src>")
        ↓
dp.create_auto_cdc_flow(
    keys = ["<business_key>"],
    sequence_by = "modified_date",
    stored_as_scd_type = 1
)
```

**Cleaning applied along the way:**

- 🔤 ID normalization — `B123` → `B-123` (regex on the first letter)
- 🔢 `amount` cast to `double`, `booking_date` parsed to a real `date`
- 🚻 `gender` mapped to `M` / `F`, `name` renamed to `full_name`
- 🛫 Trailing " Airport" stripped from airport names (`regex` + `$` anchor)
- 🧹 `_rescued_data` dropped, `modified_date` (CDC column) stamped on every row

**Bonus:** a `silver_buisness_mv` view joins all four silver tables on their natural keys — a clean, wide view for the business layer.

---

## 🥇 Gold — The Star Schema (Config-Driven)

### 📐 The Dimension Recipe

Every dimension notebook runs the **same 7-step pattern** — only the parameters change:

```
1️⃣ Parameters        →  source, target, key columns, CDC column, surrogate key name
2️⃣ Last Load Date    →  max(CDC) from target; 1900-01-01 on first load; override = backdated refresh
3️⃣ Incremental Pull  →  only rows where modified_date >= last load
4️⃣ Old vs New        →  compare source vs target (empty placeholder on first run)
5️⃣ Enrich           →  surrogate key = maxKey + 1 + monotonically_increasing_id, create/update dates
6️⃣ Union            →  old records + enriched new records
7️⃣ Upsert (SCD-1)   →  Delta MERGE: update matched, insert not matched
```

### 💎 The Fact Builder

The `gold_fact` notebook takes it further: a **dynamic SQL generator** reads a config list of dimensions — table, alias, join keys, surrogate key — and builds one join query pulling every surrogate key into the fact table. Then the same SCD-1 MERGE lands it.

> ### 🪄 The magic trick
> **One pattern + a handful of parameters = any dimension. One config list = any fact table.**
> That's metadata-driven pipeline design — the same principle behind enterprise frameworks.

### 🗄️ The Gold Data Model

```
   dim_customers ─────┐
    (dimCustomerKey)  │
                      ├──▶  fact_bookings
   dim_flights ───────┤     (amount, booking_date, modified_date,
    (dimFlightKey)    │      + dimCustomerKey, dimFlightKey, dimAairportsKey)
                      │
   dim_airports ──────┘
    (dimAairportsKey)
```

Every booking row is verified to join to all three dimensions — zero null keys, zero orphans.

---

## 📂 Project Structure

```
flightsDE/
├── Notebooks/
│   ├── bronze.ipynb              🥉 Auto Loader ingestion (widget-driven, per source)
│   ├── silver.ipynb              🔍 Bronze/silver exploration
│   ├── srcParameters.ipynb       ⚙️ Source list + task values (For Each jobs)
│   └── gold/
│       ├── fact_nb/
│       │   └── gold_fact.ipynb   💎 Dynamic fact table builder → fact_bookings
│       └── dimensions_nb/
│           ├── goldDim.ipynb     📐 Dimension template (flights)
│           └── dimAirports.ipynb 📐 Airports dimension
├── DLT/
│   └── dlt_pipeline.py           🥈 Lakeflow SDP pipeline (bronze → silver)
└── README.md                      📖 You are here
```

---

## 🚀 How to Run the Pipeline

1. 📥 Drop the raw CSVs into `rawdata/` under each source folder in the raw volume
2. 🥉 Run the **bronze** notebook (or the For Each job) — Auto Loader lands them in Delta
3. 🥈 Start an **update** on the Lakeflow pipeline — silver tables refresh incrementally
4. 📐 Run the **dimension** notebooks — each one is just parameters + the recipe
5. 💎 Run **gold_fact** — the fact table upserts with fresh surrogate keys
6. 📊 Query `workspace.gold.*` from any BI tool

> ⚡ Re-running never reprocesses the world — incremental pulls and SCD-1 merges keep every run light.

---

## 🧠 Concepts in the Toolbox

| Domain | What was used |
| :--- | :--- |
| 📥 Ingestion | Auto Loader, schema inference, `_rescued_data`, streaming checkpoints |
| 🌊 Streaming | `readStream`, `trigger`, query handles, `awaitTermination()` |
| 🏗️ Declarative pipelines | SDP decorators, temporary views, streaming tables, AUTO CDC flows |
| 🕰️ Data modeling | SCD-1, surrogate keys, CDC columns, star schema, old-vs-new comparison |
| ⚙️ Automation | widgets, task values, For Each jobs, config-driven notebooks |
| ☁️ Platform | Unity Catalog, volumes, Delta MERGE, serverless compute, Spark Connect |

---

## 🐛 The Debugging Hall of Fame

Every mistake below is now a permanent lesson:

- ⏰ `mm` is **minutes**, `MM` is **months** — Spark date patterns are case-sensitive
- 🥊 `{x}` outside an f-string is a **set literal**, not a variable — and Spark will not add a set to a column
- 🧭 `checkpoints/` vs `checkpoint/` — one letter apart, totally different jobs
- 📍 `DeltaTable.forName` for managed tables; `forPath` only works where a Delta path actually exists
- 🙈 A Python cell never renders a DataFrame unless you call `.display()` on it
- 🌊 A bare `.start()` returns immediately — always hold the query and await termination, or it can die silently
- 🔤 The #1 bug class in config-driven pipelines: **parameter typos** — the logic is only as right as its parameters

---

## 🔭 Roadmap

- [ ] ➕ Add data quality expectations to the silver pipeline
- [ ] 🧹 Rename `dimAairportsKey` → `dimAirportsKey` (the famous double-a)
- [ ] 📊 Build a dashboard on top of the gold star schema
- [ ] 🤖 Turn the dimension notebooks into parameterized jobs (no copy-paste per table)
- [ ] 🧬 Extend to SCD-2 dimensions with current/expired flags
- [ ] 🔭 [![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/rajupatel07/flightsDE)

---

<p align="center">
  <em>Built as a hands-on learning project — from raw files to a governed star schema.</em><br/>
  <strong>🛫 flightsDE · Silver to Gold, the incremental way ✈️</strong>
</p>
