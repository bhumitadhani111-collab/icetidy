# icetidy

[![CI](https://github.com/bhumitadhani111-collab/icetidy/actions/workflows/ci.yml/badge.svg)](https://github.com/bhumitadhani111-collab/icetidy/actions/workflows/ci.yml)

![icetidy](assets/hero.png)

icetidy maintains an Apache Iceberg table that a building-sensor stream has fragmented into thousands of tiny files. It plans compaction as a budgeted optimisation (bin-pack small files, rank partitions by files avoided per byte rewritten and by how often each partition is read), then expires snapshots and sweeps orphan files. Before any step it records an order-independent content checksum of every snapshot and tag, and after each step it re-reads them: the run stops with a non-zero exit at the first snapshot that no longer returns the same rows. All data is synthetic and the lake is a local SQLite-catalog pyiceberg table, so everything runs offline.

## The problem

A facilities company streams temperature, occupancy and energy readings from commercial buildings into an Iceberg table every few minutes. Each micro-batch commits one small Parquet file and one snapshot, so queries open thousands of files a day and the table metadata grows with every commit.

The routine fixes for that are also the riskiest operations on a lake. Compaction rewrites data under live readers. Expiring snapshots removes the history that time travel depends on. An orphan sweep deletes files nobody references, and if its idea of "referenced" is wrong, it deletes a file that a retained snapshot or an audit tag still needs. Nothing fails at that moment; time travel breaks later, when someone asks for month-end data.

icetidy treats maintenance as something to plan and to prove. The plan spends a rewrite budget where it removes the most files from the most-read partitions. The proof is a checksum comparison for every retained snapshot and tag around each step, and the sweeper computes what is reachable twice, by independent methods, and refuses to delete anything if they disagree.

## How it works

```mermaid
flowchart LR
    W["Micro-batch writer<br/>one small file and one<br/>snapshot per commit"] --> T[("Iceberg table<br/>SQLite catalog")]
    T --> I["Inspector<br/>files, bytes, small-file<br/>ratio per partition"]
    I --> P["Budgeted planner<br/>first-fit-decreasing groups,<br/>benefit per byte, quiet window"]
    P --> C["Compactor<br/>one overwrite snapshot<br/>per partition"]
    C --> E["Expirer<br/>never a tag or branch head"]
    E --> S["Orphan sweep<br/>reachable set from two methods"]
    V{"Snapshot checksum verifier<br/>baseline taken before maintenance,<br/>compared after every step"}
    C -.-> V
    E -.-> V
    S -.-> V
```

1. `simulate` builds a lake that behaves like a busy writer: appends of a few hundred rows each, late appends into an old day, a schema change halfway through (add `co2_ppm`, rename `energy_wh` to `energy_wh_import`, promote `occupancy` from int to long), a tag `audit-month-end` on an early snapshot, and Parquet files from a crashed writer that were never committed.
2. `inspect` reads `inspect.files()`, `entries()`, `snapshots()` and `manifests()` and reports, per day partition, file count, bytes, a size histogram and the small-file ratio (files below a quarter of the target size), plus snapshot count, manifest count and metadata JSON bytes.
3. `plan` packs the files of each partition that are below the target size into groups of at most the target (first-fit-decreasing, single-file groups dropped). A partition's benefit is (files in groups - groups) x reads per day from the access log; its cost is the bytes it rewrites. Partitions are taken in benefit/cost order until `--budget-bytes` is spent, and a partition written within `--quiet-minutes` is skipped so compaction does not race the writer.
4. `compact` reads each group's files with `ArrowScan`, writes one Parquet file per group, adopts it with `parquet_file_to_data_file` and commits one `overwrite` snapshot per partition. Row count and checksum of every group are compared before the commit.
5. `expire` removes snapshots outside the last N on the main branch (optionally also older than a cutoff), and refuses any request that names a tagged snapshot or a branch head.
6. `sweep` lists files under the table location that are not reachable and are older than the grace period, with a reason for each. It deletes only with `--delete`, only files under `data/` and manifest Avro files under `metadata/` (anything else unreferenced is reported and left alone), and re-checks every file against the reachable set immediately before unlinking it.
7. `maintain` runs 4 to 6 in order with the verifier between steps and writes `maintenance-report.json`; `report` renders it.

## Quick start

```bash
python -m venv .venv && . .venv/bin/activate      # Python 3.11 or newer
pip install -e ".[dev]"

# a small lake (a few seconds), then one verified maintenance run
icetidy simulate --lake lake --config small
icetidy inspect  --lake lake --target-bytes 8192
icetidy plan     --lake lake --target-bytes 8192 --quiet-minutes 5
icetidy maintain --lake lake --target-bytes 8192 --quiet-minutes 5 --grace-minutes 10 --delete
icetidy report   --lake lake

# the larger lake used for the example below (about 70 s to build, 35 s to maintain)
icetidy simulate --lake lake-demo --config demo --seed 7
icetidy maintain --lake lake-demo --target-bytes 32768 --budget-bytes 700000 \
    --grace-minutes 10 --delete
```

`maintain` sweeps in dry-run mode unless `--delete` is given. `--grace-minutes` and `--quiet-minutes` must be at least 5, because files and partitions that young can belong to a writer that has not committed yet; `--unsafe-grace` lifts the floor. The `lake/` directories are git-ignored. The data files here are a few KiB, so `--target-bytes` is scaled down from the usual 128 MiB.

Each step is also a command of its own (`compact`, `expire`, `sweep`; `--verify` is on by default for the first two and for `sweep --delete`), and `--help` lists every option.

## Example output

`icetidy maintain` on the demo lake: 10 days, 603 commits (600 micro-batches and 3 late appends), 38,448 rows, 40 buildings, a 32 KiB target and a 700,000-byte rewrite budget. Days 9 and 10 are read 20 times a day, the others once. The plan below is the top of the table, ordered as the planner ranked it; the last day written (2026-11-25) is skipped because the writer committed to it moments earlier. Partition dates are the days before the run.

```text
                        Before / after
┏━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━┓
┃ metric                                ┃    before ┃   after ┃
┡━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━┩
│ data files                            │       603 │     443 │
│ mean file size                        │   3.7 KiB │ 4.0 KiB │
│ manifests                             │       603 │     427 │
│ snapshots                             │       603 │       4 │
│ metadata JSON                         │ 437.3 KiB │ 6.2 KiB │
│ planned files, benchmark scan         │       120 │      69 │
│ DuckDB query wall time (not asserted) │  239.3 ms │ 39.7 ms │
└───────────────────────────────────────┴───────────┴─────────┘
               Compaction plan (files = before, bytes = rewritten)
┏━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━┳━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━┓
┃ partition  ┃ status      ┃ files ┃ groups ┃   bytes ┃ reads/day ┃ benefit/MiB ┃
┡━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━╇━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━┩
│ 2026-11-24 │ selected    │    60 │      8 │ 243,978 │        20 │     4,383.8 │
│ 2026-11-16 │ selected    │    63 │      7 │ 223,129 │         1 │       263.2 │
│ 2026-11-17 │ selected    │    60 │      7 │ 213,122 │         1 │       260.8 │
│ 2026-11-18 │ over_budget │    60 │      7 │ 213,382 │         1 │       260.4 │
│ 2026-11-19 │ over_budget │    60 │      7 │ 213,268 │         1 │       260.6 │
│ 2026-11-20 │ over_budget │    60 │      7 │ 213,287 │         1 │       260.6 │
│ 2026-11-21 │ over_budget │    60 │      8 │ 244,611 │         1 │       222.9 │
│ 2026-11-22 │ over_budget │    60 │      8 │ 244,607 │         1 │       222.9 │
└────────────┴─────────────┴───────┴────────┴─────────┴───────────┴─────────────┘
      Orphan sweep (deleted 724, grace 10 min)
┏━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━┳━━━━━━━━━━━┓
┃ reason                       ┃ files ┃     bytes ┃
┡━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━╇━━━━━━━━━━━┩
│ unreferenced_data_file       │    63 │   258,729 │
│ unreferenced_manifest        │    59 │   295,497 │
│ unreferenced_manifest_list   │   602 │ 8,990,808 │
│ skipped (younger than grace) │     1 │           │
└──────────────────────────────┴───────┴───────────┘
        Checksums verified (head 38448 rows,
                 ee9f39e2095d2940)
┏━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┓
┃ after step ┃ snapshots re-read ┃ tags            ┃
┡━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━┩
│ compact    │               606 │ audit-month-end │
│ expire     │                 4 │ audit-month-end │
│ sweep      │                 4 │ audit-month-end │
└────────────┴───────────────────┴─────────────────┘
```

Reading it:

- Three partitions fit the budget. The hot day 2026-11-24 goes first because each byte rewritten there removes 20 reads' worth of file opens; the two oldest cold days fill the rest. 160 files disappear (603 to 443), and the benchmark scan over the two hot days plans 69 files instead of 120. Day 2026-11-25 is untouched, so the benchmark scan still pays for its 60 files.
- The mean file size barely moves because the rewritten files are smaller than the sum of their inputs: sorted rows compress about four times better than 64-row micro-batches. The planner only sees input bytes, so a group sized to 32 KiB of input becomes a file of roughly 7 KiB.
- Retaining the last 3 snapshots keeps the three compaction snapshots plus the tag. Everything else (602 snapshots) is expired and the metadata JSON drops from 437 KiB to 6 KiB.
- The sweep found 724 unreferenced files: the data files, manifests and manifest lists only expired snapshots used, plus 4 of the 5 planted crash leftovers. The fifth was written minutes before the run and is younger than the grace period, so it is skipped.
- The checksum proof re-read all 606 snapshots (the 603 that existed plus the 3 compaction snapshots) after compaction, then the 4 retained ones after expiry and after the sweep. The tag `audit-month-end` reads the same rows as before maintenance. DuckDB timings are reported, not asserted.

## Design decisions

**Plan by input bytes, rank by benefit per byte.** The planner packs on the file sizes it can see, so it can state exactly which files each group replaces and what it costs. The price is that output size is not known in advance: Parquet written from time-sorted rows compresses much better than micro-batches, and the rewritten files come out well below the target (see the example). A plan could sample the compression ratio first; this one does not, and the report shows file counts and planned files for a real query instead of leaning on mean file size.

**Reachable means live entries of the snapshots that remain.** The sweeper counts a data file as reachable if a manifest of a retained snapshot lists it with status ADDED or EXISTING. A file that a retained snapshot's manifest mentions only as a DELETED entry (what an overwrite writes for the files it replaced) is not reachable, because no query on that snapshot reads it. This is what lets compaction reclaim space once its predecessors expire. It is less conservative than treating every mention as a reference, and the checksum proof is what makes that safe to rely on.

**Two reachable sets that must agree.** Both include the statistics and partition-statistics files the table metadata names. One comes from `inspect.snapshots()/all_manifests()/all_files()` and the loaded metadata, the other from reading each retained snapshot's manifest list and manifests directly and the raw metadata JSON. Both sit on pyiceberg's Avro reader, so they catch logic errors in either path (a missed manifest, a snapshot filter) but not a bug in the reader itself; the end-to-end checksum covers that. The sweep also refuses to run unless every reachable path exists and resolves (`realpath`) under the table location, so a symlinked root or moved table cannot make live files look unreferenced; paths are compared resolved. Candidates must also be older than the grace period, metadata JSON files are never candidates, and a candidate is checked against a freshly computed reachable set (recomputed if the table commits during the sweep) before each unlink. If one candidate in the list is reachable, nothing is deleted.

**The proof is a multiset hash, read the way a query engine reads.** A snapshot's fingerprint is its row count plus the sum modulo 2^64 of a 64-bit BLAKE2 hash of each canonicalised row, so it ignores row order, column order and integer width but counts duplicates. Each snapshot is read through its own schema, so a snapshot from before the rename is checked as `energy_wh`. The cost is a full read of every live file on each pass; within a pass a file shared by many snapshots is read once. The head and tagged snapshots are planned with pyiceberg's own `scan().plan_files()`; the rest are planned from cached manifests. A 64-bit sum is not collision-proof, it is a guard against deletion and rewriting mistakes rather than against an adversary.

**Retention counts snapshots, and compaction creates its own.** `--retain-last 3` after a three-partition compaction keeps those three compaction snapshots, each of which still references the layout of the days not yet compacted at that point. Files from the old layout therefore survive until a later run expires those snapshots. Reclaiming them sooner means retaining fewer snapshots, which is a policy choice left to the operator.

**Simulated time is real time with the past rewritten.** The simulator back-dates snapshot timestamps (by replacing the clock pyiceberg stamps commits with while it runs) and file modification times so that a four-day lake exists in seconds. The planner's quiet window reads the commit time of the snapshot that added each file; the sweeper's grace period reads file modification time, because that is all a local filesystem (or an object listing) says about a file no snapshot mentions.

## Testing

```bash
pytest -q
ruff check . && ruff format --check .
```

All tests are offline and take about 50 seconds. The lake-level tests use the tests-size simulation (40 buildings, 4 days, 15,408 rows in 120 micro-batch appends plus 3 late appends into day 1, schema change after commit 60, tag on snapshot 50, 5 planted leftovers) and assert exact values:

- per-day file counts from `inspect` equal the writer's record;
- the first-fit-decreasing fixture `[90, 60, 50, 40, 30, 20, 10]` KB with a 100 KB target gives `[[90, 10], [60, 40], [50, 30, 20]]`, and a file larger than the target stays alone;
- a partition read 20 times a day is chosen before one read once a day, a budget below the smallest partition selects nothing, and the plan JSON is byte-identical across runs;
- compaction keeps the current snapshot's row count and checksum, adds one snapshot per compacted partition, and removes exactly (files in groups - groups) files per partition; every earlier snapshot reads an identical checksum afterwards;
- retaining the last 3 leaves those plus the tagged snapshot, the tagged snapshot reads its original checksum, and expiring it by id is refused;
- the sweep's dry-run candidates equal, exactly, the 4 old leftovers plus the files, manifests and manifest lists used only by expired snapshots, computed in the test from `inspect` output captured before expiry; the leftover younger than the grace period is not a candidate;
- a day that spans the schema change compacts to rows with null `co2_ppm` for the old rows and `occupancy` stored as int64;
- injecting a reachable file into the sweep's candidate list makes the sweeper refuse, the CLI exit non-zero, nothing get deleted and every checksum stay unchanged;
- files named only by table-metadata statistics survive a sweep, unreferenced files outside `data/` and manifest Avro are reported but never deleted, and a symlinked table root, a referenced file outside the root or a missing referenced file are handled or refused;
- a grace or quiet window below 5 minutes is refused unless `--unsafe-grace` is given;
- `maintain` reports compaction, plan and non-local-lake errors as a one-line message with exit code 1;
- corrupting or deleting a file a retained snapshot reads makes `maintain` stop with a non-zero exit that names the snapshot.

## Project layout

```text
src/icetidy/
  lake.py        SQLite catalog, table schema, partition spec, path helpers
  clock.py       simulated clock for snapshot timestamps
  synth.py       seeded readings, micro-batch writer, schema change, tag, crash leftovers
  parquetio.py   Parquet files with field ids that the table can adopt
  inspector.py   per-partition and table-wide statistics
  planner.py     first-fit-decreasing groups, benefit/cost selection under a budget
  compactor.py   read a group, write one file, commit one overwrite per partition
  expirer.py     expiry selection that refuses tags and branch heads
  sweeper.py     two-method reachable set, candidates with reasons, guarded deletion
  safety.py      floor on grace and quiet windows
  verify.py      content checksums, baseline capture, per-step comparison
  maintain.py    the full run, benchmark query, report JSON
  report.py      Rich tables for the report
  cli.py         Typer commands
tests/           planner, simulator and inspector, compaction, expiry and sweep, sweep safety, verifier, CLI
.github/workflows/ci.yml
```

## License

MIT. See `LICENSE`.

## Maintainer

Maintained by Bhumi Ashokbhai Tadhani, an AI Product Manager working across AI products and enterprise cloud platforms.

- Email: [bhumiat32@gmail.com](mailto:bhumiat32@gmail.com)
- LinkedIn: [linkedin.com/in/b-t-0135823aa](https://www.linkedin.com/in/b-t-0135823aa)