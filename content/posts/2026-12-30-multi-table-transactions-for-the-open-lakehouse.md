---
title: "Multi-Table Transactions: The Open Lakehouse's Glaring Gap"
date: 2026-12-30
draft: false
tags: ["iceberg", "polaris", "transactions", "lakehouse", "spark", "trino"]
summary: "Proprietary platforms give you BEGIN/COMMIT across tables; the open lakehouse still doesn't. A working proof of concept on Apache Polaris, what has changed since Lakehouse Day EU in October, and the open proposal that needs your voice."
---

Run two `INSERT` statements against two Iceberg tables in Spark or Trino, and you get two independent commits. Between them there is a moment when one table has changed and the other hasn't — and anyone who reads in that moment sees data that should never have existed.

Warehouses solved this decades ago. Snowflake gives you `BEGIN ... COMMIT` across tables, including its managed Iceberg tables. Databricks made multi-statement, multi-table transactions generally available this year for Unity Catalog managed tables. The open lakehouse — Iceberg, an open REST catalog, Spark, Trino — has no equivalent. If you want transactions across tables today, you get them inside one vendor's platform, or you don't get them.

I think that is the single biggest correctness gap left in the open lakehouse, and I've been working on closing it. I presented a working proof of concept at [Lakehouse Day EU](https://www.youtube.com/watch?v=82RvxvLq4jU) in Glasgow this October. This post is the written version: why the gap matters, what the approach is, what has changed since the talk, and where it needs help.

### The problem, in two pictures

**Partial writes.** A nightly job loads new customers and the orders they placed. Today that is two commits:

```
after customers commit   →  customers with no orders     (harmless)
after orders commit      →  orders, customers missing    (✗ broken joins, wrong totals)
```

This isn't a crash scenario. Even when every write succeeds, the two tables publish at two different instants, so the inconsistent window opens on *every* run. A crash just makes it permanent.

**Torn reads.** A report joins `orders` and `customers`. Engines resolve one table at a time, so if a writer commits between the two lookups, the join runs against `orders` as of 10:00:00 and `customers` as of 10:00:02 — a state that never existed. Re-run it and the problem usually disappears, which is exactly what makes it so expensive to debug.

The same shape is everywhere: an event log and the state it drives, a record and its audit entry, a debit and its matching credit, a set of staging tables promoted to production as one release.

### Why the existing tools aren't enough

Iceberg has excellent building blocks, but none of them are the right shape:

- **Single-table commits** make each table correct on its own. Two atomic commits are still two events with a visible seam between them.
- **The REST catalog's multi-table commit** can apply changes to several tables atomically — but only as a one-shot bundle that a single client prepares in advance. There's no `BEGIN`/`COMMIT` around multiple statements, no consistent read point while you prepare it, and SQL engines don't expose it.
- **Time travel** reads one table at a known point. It can't tell you *which* points across tables belong together, and wall-clock timestamps from different writers don't line up reliably.

So teams work around it — careful write ordering, staging tables plus a "publish" step, reconciliation jobs, defensive `LEFT JOIN`s, "wait a few minutes before refreshing" — and the consistency problem leaks out of the platform into everyone's pipelines and on-call rotations.

### The approach: let the catalog coordinate

In a lakehouse, a table's current version is a pointer the catalog publishes, and a commit is the catalog swapping that pointer. Only the catalog can swap *several* pointers in one step. An engine can't, and a separate coordinator service would either become the catalog under another name or need distributed two-phase commit with it.

So the transaction lives in the catalog. The proof of concept extends [Apache Polaris](https://polaris.apache.org/) with familiar transaction verbs, and from a user's point of view it looks like this:

```sql
BEGIN TRANSACTION;
  INSERT INTO customers VALUES ...;
  INSERT INTO orders    VALUES ...;
COMMIT;
```

While the transaction is open, nobody else sees either insert. After `COMMIT`, they see both. Reads get the same treatment: under `REPEATABLE READ`, every table in the transaction resolves to one consistent instant, no matter when each read physically happens.

A few properties worth calling out:

- **No table-format change.** Transactionally written tables are ordinary Iceberg tables any tool can read.
- **No distributed two-phase commit.** The final publish is a single atomic step inside the catalog.
- **Cross-engine by construction.** Because the coordination is in the catalog, a transaction is understood by any engine that speaks to it. The demos pin Spark and Trino to the same snapshot, and split one write transaction across independent workers that become visible together at commit.
- **Additive.** A client that never calls the transaction APIs behaves exactly as it does today.

If you want to go one level deeper, the hub repo has a [plain-language explainer](https://github.com/qlong/lakehouse-transactions/blob/main/docs/explained.md) and a [how-it-works](https://github.com/qlong/lakehouse-transactions/blob/main/docs/how-it-works.md) doc; the [full design doc](https://github.com/qlong/polaris/blob/lakehouse-transactions/site/content/in-dev/unreleased/multi-table-transaction-design.md) has the protocol and schemas.

### What has changed since Lakehouse Day

The biggest change is in how writes are staged. At the talk, staged work went to new metadata files at server-assigned paths. It now uses **Iceberg table branches**: each write inside a transaction is an ordinary Iceberg commit to a staging branch of that table, invisible to anyone reading `main`. `COMMIT` moves every table's `main` to its branch in one atomic step.

That one change simplified a lot:

- **Abort is just "don't move `main`"** and delete the branches. Nothing to undo.
- **Savepoints come almost for free** — a savepoint is where each branch was, and rolling back to it resets the branches.
- **Concurrent appends rebase cleanly** onto a `main` that has moved since the transaction started, at any isolation level.
- It leans on a mechanism Iceberg already has, rather than inventing a new one.

Alongside that: the work is rebased onto **Polaris 1.10.0**; the demo runs on **stock Spark 4.1.2 and Iceberg 1.12.0** with Polaris as the only patched component; and there's been a round of hardening — opaque read handles, safe retries, and pinned reads that fail closed rather than silently falling back to the latest data.

It is still a proof of concept. Staging branches from crashed transactions aren't cleaned up yet, some endpoints need stronger authentication, and it should not be exposed to untrusted users. But it works end to end, and it's actively maintained.

### Where it stands upstream

Personal forks aren't the destination. The proposal is open in Apache Polaris as [apache/polaris#5833](https://github.com/apache/polaris/issues/5833), with a [`[DISCUSS]` thread](https://lists.apache.org/thread/d5ft79ogcxx15ccr1n1bc0rvsl14tf6v) on the Polaris dev list.

To be candid: there's been interest, but not as much traction as I'd hoped. Some of that is on me — I've had other work competing for time since October. But some of it, I think, is that multi-table transactions sound like a niche, deep-internals topic, when really they're a basic expectation that the open stack hasn't met. That's a big part of why I'm writing this.

There's also an Iceberg side. Some questions — most importantly, making sure Iceberg doesn't expire a snapshot that a live transaction still depends on — belong in the Iceberg spec, not in any one catalog. The goal there is a spec that supports multi-table atomicity cleanly for every catalog, not just Polaris.

### How you can help

You don't need to write code. The most valuable thing right now is signal:

- **If this gap affects you, say so on [apache/polaris#5833](https://github.com/apache/polaris/issues/5833)** or in the [dev-list thread](https://lists.apache.org/thread/d5ft79ogcxx15ccr1n1bc0rvsl14tf6v). A concrete use case — "we hand-roll a publish step for these tables because…" — is worth more than a +1.
- **Review the design.** Objections and prior art are welcome; an early design is far easier to change than a late one.
- **Try the demo.** Everything lives under [`demos/multi-table-transaction/`](https://github.com/qlong/polaris/tree/lakehouse-transactions/demos/multi-table-transaction) on the Polaris branch.
- **Pick up a frontier** — DDL inside transactions, snapshot-lifecycle safety, more engines, or a container image that makes the demo easy to run. These are listed in the [hub repo](https://github.com/qlong/lakehouse-transactions#open-frontiers), which also hosts [discussions](https://github.com/qlong/lakehouse-transactions/discussions).

Links:

- Hub repo: [qlong/lakehouse-transactions](https://github.com/qlong/lakehouse-transactions)
- Talk recording (Lakehouse Day EU 2026): [YouTube](https://www.youtube.com/watch?v=82RvxvLq4jU)
- Lakehouse Day EU 2026 slides: [PDF](https://github.com/qlong/lakehouse-transactions/blob/main/docs/multi-table-transactions-lakehouseday2026.pdf)
- Demo video: [YouTube](https://youtu.be/N8WxLtpk_ys)
- Polaris proposal: [apache/polaris#5833](https://github.com/apache/polaris/issues/5833)
