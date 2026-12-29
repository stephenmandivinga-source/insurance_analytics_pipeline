# Insurance Analytics Pipeline

An end-to-end insurance analytics platform on **Databricks**: raw CSV policy, claims, premium and reinsurance data lands in S3, flows through a medallion architecture (bronze > silver > gold) built entirely on a **Lakeflow Spark Declarative Pipeline** (serverless + Photon), and comes out as two published **AI/BI dashboards** - with data quality, SCD2 history tracking and fail-closed PII governance built in.

![Architecture](docs/img/architecture.svg)

This document follows the pipeline's build order. Each stage builds on the one before it, and every key architectural decision is justified in place - at the stage where it was made. It concludes with the delivery layer: the dashboards, and the business value they were built to deliver.

```text
Build order:
  1. Bronze   - raw, nothing-lost ingestion (18 sources)
  2. Silver   - typed, rule-enforced, SCD2/event tables (22 datasets)
  3. Quarantine - data-quality subsystem: index, duplicates, monitoring, retention
  4. Gold     - star schema of materialized views (11 dims + 8 facts)
  5. Governance - fail-closed PII tagging, masking, ABAC
  6. Deployment - Declarative Automation Bundle (dev / prod)
  7. Dashboards - Executive Financial + Quarantine Operations (business value)
```

### Repository layout

```text
insurance_analytics_pipeline/            # Git repo (main)
|-- README.md
|-- docs/img/                            # architecture diagram + dashboard screenshots
`-- insurance_analytics/                 # Declarative Automation Bundle
    |-- databricks.yml                   # targets: dev (development mode), prod (production mode)
    |-- resources/
    |   |-- insurance_analytics_pipeline.pipeline.yml   # the Lakeflow SDP pipeline
    |   |-- executive_financial.dashboard.yml
    |   `-- quarantine_operations.dashboard.yml
    `-- src/insurance_analytics_pipeline/
        |-- transformations/
        |   |-- bronze/load_bronze_data.py        # registry-driven ingestion (18 tables)
        |   |-- silver/                           # 18 table files + quarantine.py + 3 MVs
        |   |-- gold/                             # 11 dim .sql + 8 fact .sql + 6 legacy views
        |   `-- utils/                            # casting.py, constraints.py (the rulebook)
        |-- operations/quarantine_retention.py    # 90-day quarantine purge
        |-- governance/pii_masking.sql            # tags + masks + ABAC policies (DDL of record)
        |-- explorations/                         # ad-hoc analysis notebooks
        `-- *.lvdash.json                         # both dashboard definitions
```

---

## Stage 1 - Bronze: raw, nothing-lost ingestion

Eighteen insurance sources (policy holders, policies, coverages, riders, underwriting logs, risk classifications, beneficiaries, status history, geographic risk zones, product catalog, claim master, assessments, reserve ledger, disbursements, premiums schedule, reinsurance treaties, retention limits, agent commissions) stream in from `s3://insurance-bk2026/insurance/` as 18 streaming tables - each clustered on its grain key, with change data feed enabled for the downstream batch views.

### Decision: registry-driven deterministic graph

Bronze ingestion is driven by a hard-coded `BRONZE_TABLES` registry (table -> grain key) instead of listing S3 directories at parse time.

**Why:** listing storage while the pipeline graph is being built makes the DAG depend on bucket contents at that moment - nondeterministic dry runs, and `dbutils.fs.ls` is unsupported on serverless. A registry makes the graph explicit and deterministic: adding a source is exactly one registry entry (plus its silver and quarantine consumers, in the same change). The same pattern repeats downstream (`QUARANTINE_TABLES`, `TABLE_ID_COLUMNS`), so the whole graph reads as data, not control flow.

### Decision: raw-as-string, rescue mode - nothing is ever silently lost

Every bronze column lands as string (`cloudFiles.inferColumnTypes=false`), and `schemaEvolutionMode=rescue` keeps unparseable lines **in-table** in a `_rescued_data` column.

**Why:** nothing can fail at bronze; malformed values are preserved verbatim and caught downstream by silver's `try_cast` + expectations + quarantine. This deliberately replaces the legacy `cloudFiles.badRecordsPath` side-volume design - that option was removed from Spark and is rejected at runtime, while in-table rescue keeps every delivered line inside bronze, always recoverable for replay. Bronze keeps the exact source value, which is the raw payload any quarantine/replay tooling will need.

---

## Stage 2 - Silver: typed, rule-enforced, SCD2

Each silver table passes through two pipeline-private views before materializing, and the split is deliberate:

* **Typed view** - bronze -> snake_case columns with real types via safe `try_cast`. No rules applied. This branch point is shared by enforcement (the clean view), duplicate accounting, and the quarantine flows, so every consumer sees rows in the same typed state.
* **Clean view** - the `constraints.py` rulebook applied as pipeline expectations: `drop`-tagged rules drop the row (and index it in `central_quarantine` with severity `drop`), `warning`-tagged rules flag it (indexed too, with severity `warning`, but the row still loads into silver). Duplicate re-deliveries within 24 hours are dropped under a watermark.

### Decision: safe casting at the silver boundary

All type conversion goes through `try_cast` (`utils/casting.py`): an unconvertible value becomes NULL instead of failing the pipeline. That NULL is then caught by the NOT NULL / range expectations in `utils/constraints.py`, so the row is **quarantined rather than dropped or fatal**. Type expressions are whitelisted before interpolation into SQL.

### Decision: one rulebook drives enforcement *and* quarantine

`utils/constraints.py` holds every drop/warning rule once. The clean views apply it via the `@apply_rules` decorator (-> `dp.expect_or_drop` / `dp.expect`); the quarantine flows derive their bad-rows predicate from the *same* lists, using `(constraint) IS NOT TRUE` so a NULL result counts as a violation - matching expectation semantics exactly.

**Why:** enforcement and quarantine can never drift apart. This closed a real bug: an earlier predicate used `NOT (constraint)`, which silently *missed* NULL-input violations (e.g. a NULL `gender`), so quarantined rows and dropped rows disagreed.

### Decision: SCD2 for entities, append-only for events

Entities (policy holders, policies, products, treaties, ...) are SCD2 dimensions via Auto CDC, keyed by their natural grain (`customer_id`, `policy_number`, ...), giving full history as `__START_AT`/`__END_AT`. Facts that are genuinely events (premium schedule entries, disbursements, status changes, underwriting logs, assessments, reserve movements, riders) are **append-only**: one row per delivery, re-deliveries dropped under the watermark and accounted for by the duplicate MVs - events never mutate.

**Why:** history-preserving dimensions answer "what did we know at the time" (point-in-time joins on `valid_from`/`valid_to`); treating events as append-only keeps their tables unbounded-write and exactly-once-delivery, which is what the facts layer wants.

---

## Stage 3 - Quarantine: the data-quality subsystem

### Decision: quarantine v2 - an INDEX, not a copy

`central_quarantine` stores, per bad row: the source table, a `grain_key` **pointer into immutable all-strings bronze**, a `severity` marker - `drop` rows are excluded from silver, `warning` rows are flagged but still loaded - the exact violated rule names, and the typed values as JSON. Raw values are never duplicated into quarantine.

**Why:**

* **PII safety** - bronze stays the single raw store; quarantining never creates a second copy of raw personal data (which would need its own masking, tagging and retention regime).
* **Attribution** - `violated_rules` says *exactly* which rules failed, derived from the same rulebook as enforcement.
* **Idempotency** - a 24-hour watermark dedup on `(source_table, grain_key)` means a bad key re-delivered within 24h is captured once; re-captures further apart are kept as audit history. Full refreshes replay each bad key exactly once.

### Decision: bounded enforcement, complete accounting for duplicates

Streaming dedup (`dropDuplicatesWithinWatermark` with a 24-hour watermark) bounds dedup state so it never grows forever, but it is best-effort by design. Two batch materialized views provide the **complete** audit:

* `duplicate_quarantine` - one row per grain key delivered more than once, per silver natural key; scans the full bronze delivery history where `groupBy` is legal.
* `duplicate_record_quarantine` - the rejected *records* themselves, row-level, driven by the `DUPLICATE_UNIQUE_KEYS` registry (one entry per cross-row uniqueness rule - adding a rule is one registry line, no new dataset).

**Why MVs:** cross-row detection is only legal in batch, and MV recompute is idempotent - re-scanning bronze never re-quarantines the same duplicate. Nothing escapes: not same-batch duplicates, not stragglers arriving after the watermark evicts a key.

### Decision: bounded audit data + proactive monitoring

Quarantine rows are purged after **90 days** by a weekly Lakeflow Job (raw data stays in bronze, so nothing of value is destroyed - the audit window is simply bounded). `quarantine_rate_daily` tracks quarantined vs ingested rows per table per day, and a SQL alert fires when any table's 7-day rolling rate exceeds **0.5%** (checked every 4 hours).

---

## Stage 4 - Gold: a star schema of materialized views

Nineteen materialized views: **11 dimensions** projecting silver's SCD2 history (`__START_AT`/`__END_AT` become `valid_from`/`valid_to`) - including a conformed `dim_date` (2015-2040, calendar attributes, ISO weeks, South African public holidays, calendar-aligned fiscal calendar) - and **8 facts** that join to **current versions only** (`__END_AT IS NULL`) for stable analytics, aggregating event tables per claim/policy where needed to avoid one-to-many inflation.

### Decision: retention limits get their own dimension

Retention limits are 1:N per treaty (~1.58 rows per treaty, verified) - denormalizing them into `dim_reinsurance_treaty` would fan out the treaty grain, so they live in `dim_retention_limit`, keyed by `limit_id` with an FK to the treaty (the same pattern as `dim_risk_classification`).

**Why:** grain integrity. A dimension whose row count explodes per join breaks every aggregate that touches it; the separate dimension keeps each fact row exactly one treaty, exactly one limit.

---

## Stage 5 - Governance: fail-closed PII protection

* **20 governed tags** (`class.za_id_number`, `class.phone_number`, `class.name`, `class.date_of_birth`, `class.gender`, `class.secret`) on PII columns across bronze, silver and gold.
* **4 catalog-scope ABAC column-mask policies** over two mask UDFs (`mask_pii_text`, `mask_pii_date`), which return masked values unless the caller is in the account-level group `insurance-pii-readers`. Fail-closed by design; group membership engages unmasking automatically.
* `governance/pii_masking.sql` is the DDL of record, cross-checked against live catalog state.
* Central quarantine stores typed values only (no raw PII blob); the Quarantine Operations dashboard deliberately excludes `typed_record` from its datasets.

**Why fail-closed:** an allow-list policy (mask unless explicitly denied) leaks by default - one missed grant, one new team, one cloned notebook and personal data is exposed. A deny-by-default policy fails toward safety: the worst case of a misconfiguration is a masked column, not a leaked ID number.

---

## Stage 6 - Deployment: one declarative bundle

The whole layer is one Lakeflow Spark Declarative Pipeline (serverless, Photon, triggered/batch mode) - the platform owns orchestration, expectations, Auto CDC and incrementalization. Deployment is a Declarative Automation Bundle with `dev` (sandbox-prefixed resource names, paused triggers, development pipeline mode) and `prod` (production mode) targets; `bundle validate --strict` passes on both.

**Why:** the bundle makes the environment reproducible from Git - the same source that built the live pipeline and dashboards can deploy an isolated dev sandbox or a fresh workspace without manual UI steps.

---

## Operations runbook

**Replay a quarantined record**

1. `SELECT violated_rules, typed_record FROM insurance.silver.central_quarantine WHERE source_table = '<table>'` - diagnose.
2. Join `insurance.bronze.<table>` on the grain key - bronze is all-strings, so the original malformed value is intact.
3. Fix the source file and re-drop it into the S3 source path; the pipeline re-ingests naturally and the fixed rows pass. Quarantine rows remain as audit history (and age out at 90 days).

**Add a source table** - one `BRONZE_TABLES` entry (bronze), one rules getter + typed/clean views (silver), one `QUARANTINE_TABLES` entry (quarantine). Do not copy-paste flow blocks; the registries drive the graph.

**Add a cross-row uniqueness rule** - one entry in `DUPLICATE_UNIQUE_KEYS` (`utils/constraints.py`); `duplicate_record_quarantine` picks it up with no new dataset.

**Known caveat** - a pipeline FULL REFRESH replays bronze and can resurrect old quarantine rows (`quarantined_at` = the delivery's `ingested_at`); the next weekly retention purge removes them.

## Documentation map

| Topic | Where |
| --- | --- |
| PII tags, masks, ABAC policies (DDL of record) | `src/insurance_analytics_pipeline/governance/pii_masking.sql` |
| Drop/warning rulebook per table | `src/insurance_analytics_pipeline/transformations/utils/constraints.py` |
| Quarantine design + replay | `src/insurance_analytics_pipeline/transformations/silver/quarantine.py` |
| Bundle targets & deployment | `insurance_analytics/databricks.yml`, `resources/*.yml` |

---

## Stage 7 - Dashboards: the business value

The pipeline exists to feed two published AI/BI dashboards. The images below are **rendered directly from the live `insurance.gold` / `insurance.silver` tables** (every figure is the real, verified number) as a visual stand-in for the dashboards - open the published dashboards in the workspace for the interactive versions. Both are **viewer-run** (`embed_credentials=false`): queries execute as the viewing user, so Unity Catalog ABAC mask policies apply per person - PII columns come back masked unless the viewer is in `insurance-pii-readers`. Leadership-grade numbers are therefore safe to share without shipping data to the audience.

### Executive Financial

**Overview** - premium book, claims exposure and loss performance:

![Executive Financial dashboard - overview](docs/img/dashboard_executive_financial.png)

**Claims Operations** - notification flow, adjudication mix and product concentration across the claims book:

![Executive Financial dashboard - claims operations](docs/img/dashboard_executive_financial_claims_operations.png)

**Portfolio & Premium Mix** - product and regional composition of the scheduled premium book:

![Executive Financial dashboard - portfolio mix](docs/img/dashboard_executive_financial_portfolio_mix.png)

The commercial lens: premium book vs claims exposure, loss performance by product, and the operational health of the claims funnel over the verified dataset.

| Metric | Value |
| --- | --- |
| Scheduled premium (forward book, due 2026-2036) | R 10.25 B across 632,065 policies |
| Claims paid | R 500.15 B |
| Loss ratio (paid / scheduled) | 48.8x |
| Claim status mix | Under Review 599,843 / Approved 199,870 / Paid 120,107 / Repudiated 80,180 (8.0% repudiation) |
| Quarantine rate | 0.0001% (18 bad rows across 18M ingested) |

**The business value we are after:**

1. **Pricing and portfolio steering, by line of business.** The dashboard decomposes scheduled premium, claims paid and loss ratio per line of business and per product. A loss ratio is only actionable when you can see *which book* is dragging it - leadership can identify underpriced products for repricing at renewal, flag books for reinsurance structuring, and see within one refresh whether a corrective action moved the number. The star schema makes this cut cheap: every fact row carries the conformed dimensions, so any new cut of the same data is a dashboard edit, not a data project.
2. **Reserving and severity awareness.** Claims-paid totals and severity bands (< R25k to > R150k) tell actuarial teams how losses actually distribute - not just the average, which hides the tail. That distribution drives reinsurance retention decisions (quota-share ceded vs net retained) and reserve adequacy conversations with real data instead of heuristics.
3. **Operational efficiency in the claims funnel.** Average notification lag per line of business and claims-pipeline counts (Under Review / Approved / Paid / Repudiated) expose where the funnel is slow. A long notification lag is a triple cost: slower triage, worse customer experience, and a longer fraud window. Making it visible per product line turns "claims feel slow" into "LOB X takes N extra days to notify - fix the intake process there".
4. **Underwriting quality and fraud signal.** The repudiation rate (8.0%) and its status mix show how many claims are rejected and how quickly the book moves to resolution. Spikes in repudiation by product can indicate underwriting leakage (bad risks accepted) or fraud patterns worth investigating - both are revenue-protection conversations.
5. **Trustworthy numbers.** Every figure joins to *current* dimension versions and counts each delivery exactly once (duplicate re-deliveries are deduplicated and separately accounted). A board number that changes between meetings for no reason destroys credibility; point-in-time joins and deduplicated events keep these numbers reproducible.
6. **Safe distribution.** Because dashboards are viewer-run under fail-closed PII masking, the same dashboard can be shared with executives, actuaries and external auditors without a data-governance review per audience.

### Quarantine Operations

One page (plus global Severity and Source-table filters): a pipeline KPI row, a **severity-filtered KPI row** (quarantined records, warning rows, drop rows, distinct rules violated), the quarantine-rate trend, the severity mix, violations by rule and severity, and the **weekly drop-vs-warning trend**:

![Quarantine Operations dashboard](docs/img/dashboard_quarantine_operations_overview.png)

The stewardship lens: the operational counterpart that makes the Executive dashboard's numbers *credible*. It exposes the quarantine subsystem built in Stage 3 - severity triage (**drop** = excluded from silver, **warning** = flagged but still loaded, with every violated rule attributed), rates per source table per day, and the severity trend over time - and it deliberately excludes `typed_record` so stewards can work the queue without exposing raw PII.

**The business value we are after:**

1. **Quantified trust in the data platform.** The quarantine rate (0.0001% - 18 bad rows across 18M ingested) is a *completeness SLA* on the lakehouse. When a business user asks "can I trust this number for a board pack", the answer is a measured rate, not an assurance. Trust is the precondition for adoption - this dashboard is what makes the Executive dashboard defensible.
2. **Early warning before decisions are corrupted.** The 0.5% seven-day rolling alert (evaluated every 4 hours) catches upstream file format breakage, schema drift or a broken export job *while it is still a data-operations incident* - not weeks later when a loss ratio moves inexplicably and the analysis is re-done by hand. Per-rule violation breakdowns pinpoint the offending field and upstream system immediately, and severity triage separates hard exclusions (drop) from flagged-but-loaded rows (warning), so a steward can see at a glance how much of the quarantine queue actually blocks reporting.
3. **Faster mean-time-to-recovery.** The violations view plus the replay runbook (diagnose -> recover raw value from bronze -> re-drop the corrected file) gives data stewards a repeatable procedure. What used to be a forensic exercise becomes a same-day fix, and the 90-day retention window bounds the audit cost while keeping recent incidents actionable.
4. **Revenue and financial-statement protection.** Duplicate deliveries, if counted twice, misstate premiums, claims paid and every ratio derived from them. The duplicate views prove each business event is counted exactly once - which is precisely what makes the Executive dashboard's totals safe for financial reporting.
5. **Compliance evidence.** The quarantine index (what was rejected, by which rule, when, and why it was excluded) is an auditable record that exclusion from reporting was principled, not silent. In a regulated insurance context, that is the difference between a defensible control and an unexplained data gap.
