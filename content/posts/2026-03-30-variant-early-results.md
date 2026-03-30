---
title: "Preliminary Notes on Open-Source Variant Performance"
date: 2026-03-30
draft: false
tags: ["variant", "spark", "iceberg", "json", "benchmark"]
summary: "Early benchmark results comparing JSON-as-string vs Variant on GHA data with Spark 4."
---

Recently, there's been a lot of interest in migrating from JSON-as-string columns to the new native Parquet Variant type. The design rationale is compelling: a self-describing binary encoding that avoids redundant text parsing, enables typed column access, and supports shredding — extracting frequently-accessed fields into dedicated Parquet columns for faster projection and filtering.

However, when we put this to the test using our upcoming `variant-conformance-benchmark` harness, the early numbers told a much more nuanced story. **As of March 2026**, if you are expecting a massive, out-of-the-box performance leap by simply switching to Variant in open-source Spark 4, our preliminary results suggest the engine implementations and defaults might still need some time to mature.

Here are our results, observations on current implementation gaps, and a call for datasets to help us dig deeper. This note is **educational**, not a benchmark claim. The goal is to show how different storage choices behave on the same queries and data so teams can reason about migration to `Variant` with their eyes open.

### The Setup
We ran our benchmark on **Spark 4 (local mode)**. While this benchmark was executed on a single machine with 3 timed runs, the timings are consistent and the performance patterns are reproducible, having been observed on another Intel + Linux machine as well.

* **Engine:** Testing was performed using the latest Spark master (4.x) + Iceberg main as of March 2026.
* **Dataset:** One calendar day of the GitHub Archive (GHA) dataset (2023-01-06), totaling **~4.4 million rows**. Each row is an API event with a heavy, semi-structured `payload` column where the shape depends on the event type.
* **Workload:** 14 analytics read-only queries (`c-q01` to `c-q14`) covering group bys, aggregations, nested fields, arrays, and mixed types.
* **Configurations:** We tested a matrix of data representations and storage formats: **string vs. Variant**, **shredded vs. unshredded**, and **Native vs. Iceberg**.
  * *Note on "Native":* In this benchmark, "Native" specifically means a Spark native, Hive-style Parquet table under the Spark warehouse.

> **Note on timing:** The metric reported is `query_median_s` — Spark's own query execution time extracted from its output, median of 3 timed runs, **excluding JVM startup**. Each query runs in its own `spark-sql` session (cold start), so this isolates query execution from session overhead.

### The Results: Total Query Times

Here is the sum of the median query times (Σ `query_median_s`) across all 14 queries for each configuration. The percentage column shows how much slower each configuration is compared to the fastest (String + Native, the first row):

| Representation | Table Format | Total Query Time (Σ `query_median_s`) | vs. fastest |
| :--- | :--- | :--- | :--- |
| **JSON as String** | **Native table** | **54.83 s** | — |
| Variant (Unshredded) | Iceberg table | 58.35 s | +6% |
| Variant (Unshredded) | Native table | 61.12 s | +11% |
| JSON as String | Iceberg table | 66.11 s | +21% |
| Variant (Shredded) | Native table | 80.25 s | +46% |

### The Results: Per-Query Breakdown

To see where these totals come from, here is the `query_median_s` breakdown for each query. **Bold** = fastest configuration in that row. The percentage on non-bold values shows how much slower that configuration is relative to the fastest in the same row (e.g. `5.954 (+32%)` means 32% slower than the row minimum).

The full query definitions, dataset preparation scripts, and benchmark runner are part of the upcoming open-source `variant-conformance-benchmark`. The 14 queries are grouped by access pattern:

**No semi-structured access (baseline)**
- `c-q01` — event count by type

**Shallow / scalar field access**
- `c-q02` — top 20 repos by push event count (string field)
- `c-q03` — top 20 actors by issue event count
- `c-q04` — PR count by action (opened/closed/merged) — nested payload, scalar
- `c-q05` — avg and max commit count per push event — numeric field
- `c-q07` — top 20 languages in repo creation events — NULL handling for missing field

**Array index and array-length access**
- `c-q06` — top 20 commit authors — `commits[0].author.name`
- `c-q08` — push events with more than 5 commits — array-length predicate
- `c-q12` — top 20 first label names on issues — `labels[0].name`
- `c-q13` — issues with a second label — `labels[1].name` present
- `c-q14` — top 20 second-commit authors — `commits[1]`

**Deep nested object path**
- `c-q09` — PR count by draft flag — boolean inside `payload.pull_request`
- `c-q10` — top 5 days by PR volume — ISO timestamp from nested payload
- `c-q11` — top 20 PR opener logins — `payload.pull_request.user.login`

| Query | String (Native) | Shredded Variant (Native) | Unshredded Variant (Native) | String (Iceberg) | Variant (Iceberg) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| c-q01 | 2.114 | 2.301 (+9%) | **2.112** | 2.424 (+15%) | 2.434 (+15%) |
| c-q02 | **3.067** | 3.118 (+2%) | 3.118 (+2%) | 3.277 (+7%) | 3.461 (+13%) |
| c-q03 | **2.634** | 2.921 (+11%) | 2.816 (+7%) | 2.751 (+4%) | 3.135 (+19%) |
| c-q04 | 4.930 (+9%) | 5.954 (+32%) | 4.739 (+5%) | 6.088 (+35%) | **4.514** |
| c-q05 | **4.163** | 11.771 (+183%) | 5.664 (+36%) | 5.147 (+24%) | 4.478 (+8%) |
| c-q06 | 4.804 (+17%) | 6.239 (+52%) | **4.092** | 5.776 (+41%) | 4.929 (+20%) |
| c-q07 | **3.544** | 6.013 (+70%) | 6.207 (+75%) | 4.247 (+20%) | 4.711 (+33%) |
| c-q08 | 3.700 (+2%) | 5.810 (+60%) | **3.633** | 4.732 (+30%) | 4.300 (+18%) |
| c-q09 | 4.981 (+11%) | 5.753 (+28%) | 4.985 (+11%) | 6.207 (+38%) | **4.503** |
| c-q10 | 4.946 (+26%) | 6.587 (+68%) | **3.918** | 6.164 (+57%) | 4.385 (+12%) |
| c-q11 | 5.028 (+12%) | 5.909 (+32%) | 5.094 (+14%) | 6.161 (+37%) | **4.481** |
| c-q12 | **3.518** | 5.926 (+68%) | 5.664 (+61%) | 4.123 (+17%) | 4.371 (+24%) |
| c-q13 | **3.165** | 5.740 (+81%) | 3.448 (+9%) | 3.899 (+23%) | 4.114 (+30%) |
| c-q14 | **4.235** | 6.210 (+47%) | 5.633 (+33%) | 5.112 (+21%) | 4.538 (+7%) |

### What We Observed from the Data

Looking strictly at the numbers, here is what stands out across the runs:

1. **String + Native table had the lowest total time:** On the sum of all 14 queries, the baseline JSON as String + Native table configuration was the fastest overall. This is the opposite of what the Variant design intends — `string_json` requires runtime JSON text parsing on every query, while Variant should eliminate that overhead. That the baseline outperforms both Variant configurations is unexpected and worth further investigation.
2. **Shredded Variant + Native table was the slowest:** The Shredded Variant + Native configuration resulted in the highest total query time — 46% slower than String + Native overall. Important context: all 14 queries here are **read-only**. Shredding's cost is paid at write time; at read time it should only help, by giving the reader direct access to typed columns without touching the binary blob. A read-only workload being slower with shredding than without is unexpected and needs investigation, including how `variant_get` performs against shredded vs. unshredded layouts at the Parquet reader level.
3. **The fastest configuration varies by query:** There is no single winner for every cell. String (Native), Unshredded Variant (Native), and Variant (Iceberg) all took the lead depending on the specific query row.
4. **Massive spread on `c-q05`:** Query `c-q05` showed a significant outlier. Shredded Variant natively took 11.771 seconds, while all other configurations completed the query in roughly 4.1 to 5.6 seconds. The query is a straightforward aggregation on a single numeric path. Variant version (11.771s):

```sql
SELECT round(avg(variant_get(payload, '$.size', 'double')), 6) AS avg_commits,
       max(variant_get(payload, '$.size', 'long'))              AS max_commits
FROM vcb.gha_events_variant
WHERE type = 'PushEvent'
  AND variant_get(payload, '$.size', 'long') IS NOT NULL;
```

   String equivalent using `get_json_object` (4.163s):

```sql
SELECT round(avg(CAST(get_json_object(payload, '$.size') AS DOUBLE)), 6) AS avg_commits,
       max(CAST(get_json_object(payload, '$.size') AS BIGINT))          AS max_commits
FROM vcb.gha_events_string_json
WHERE type = 'PushEvent'
  AND get_json_object(payload, '$.size') IS NOT NULL;
```

   A simple single-path numeric aggregation is precisely the case shredding should handle well. The 2–3x regression compared to every other configuration — including plain text JSON parsing — is a strong signal worth investigating.
5. **Iceberg vs. Native:** Comparing Iceberg to native mixes both format and representation. These numbers should be used directionally rather than as a strict A/B test of the Variant type alone.

### A Call for Datasets and Community Testing

On this workload, **Variant did not deliver the expected performance improvement over string**. Across 14 read-only queries, the baseline string representation was the overall fastest, and shredding — which should strictly help reads — made things worse. These results suggest the open-source Variant implementation may not yet be mature enough to treat as a default drop-in replacement for semi-structured data. This is an early data point, not a final verdict.

We are planning to open source the `variant-conformance-benchmark` — including all queries, dataset preparation scripts, and the benchmark runner — so the community can reproduce these results and run their own. If you have datasets or workloads where Variant does show a clear advantage, we want to see them. Testing on a wider variety of real-world JSON data is the best way to identify where the current implementation falls short and push the ecosystem forward.
