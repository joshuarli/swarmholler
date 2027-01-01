# Campaign: Swarmholler Density

Status: active. See the Execution checkpoint for current coverage, measured footprint and authority. Scope: a compact, offline bibliographic catalog and search engine for lawfully usable metadata, with open/public-domain and synthetic benchmark fixtures. This is not a full-text archive, content acquisition campaign, or retrieval/transport rewrite.

Companion: [Metadata Completeness and Succinct Catalog](CAMPAIGN-METADATA.md) extends the corpus to all three bibliographic families and refines shared P2/P3 storage work and qualification criteria. [Metadata Continuity](CAMPAIGN-CONTINUITY.md) plans append-only overlays for independently maintained sources while preserving the February 2026 base. Follow its source/field coverage contract and use one coordinated compact-format program; the existing measured checkpoint remains authoritative.

## Mission

Make the largest practical local catalog fit on a laptop with very limited free disk, without mandatory cloud services or dependence on a large staging disk. Optimize peak allocated bytes, installed bytes, ingest throughput, search quality, latency and RSS together. Prefer small, portable and independently verifiable artifacts. macOS arm64 is the primary qualification platform; Linux x86_64/arm64 is secondary. Keep the Python/SQLite baseline until a measured alternative earns its complexity.

## Execution checkpoint

- [Compact metadata results](benchmarks/metadata.md#searchable-compact-shadow)
  show 8.28 MiB allocated across the same 30,000 rows with full posting
  parity. The [layout sweep](benchmarks/metadata-compact.json) supports
  keeping a separate research reader while the default stays on SQLite FTS5.
- [Stratified metadata sample](benchmarks/metadata.md#stratified-shard-sample)
  extends the 32-row layout to 360,000 rows across all 36 shards. The
  [receipt](benchmarks/metadata-strata.json) verifies every field, posting
  and ordered search and projects 246.0 GiB remaining, with prefix-only
  sampling and latency qualification still open.
- [Direct full-shard metadata building](benchmarks/metadata.md#direct-full-shard-builder)
  streams pinned raw shards into schema v3 compact segments with bounded
  scratch and atomic publication. `metadata_sync.py` provides space
  admission, staged downloads with range resume, retries, build recovery,
  completed-segment resume, `--workers` bounded concurrency, disk-floor
  backpressure and offline search. All 12 `aarecords` shards (63,632,048
  rows, 17.29 GiB allocated), all 12 `aarecords_journals` shards (95,689,475
  rows, 25.82 GiB allocated), and 9 `aarecords_metadata` shards (1,026,370,988
  rows) are installed as compact v3 segments; three metadata-only shards
  remain, with `__9`/`__10` in progress. `aarecords` coverage matches the pinned manifest and legacy receipt,
  and sampled search parity passed before the legacy books worktree was
  retired.
- [Structural density measurement](benchmarks/metadata-density.md) measured
  compact v3 metadata at ~137 B/row on full shards with postings within ~4%
  of their empirical floor and rows nearly unique. Fixed 30-60 B/row targets
  and sub-50 GiB full-corpus ambitions are retired as engineering gates; a
  realistic complete catalog is near ~225 GiB. Compact v3 remains the
  production layout while coverage, full-scale search latency, durability and
  disk accounting are qualified. Columnar display compression is the sole
  substantial remaining storage candidate, subject to representative
  end-to-end evidence without latency or fidelity regression.
- The [installed metadata slice](benchmarks/metadata-slice.json) exercises
  publication, replay, offline search and disk admission on three 10k prefixes.
  The remaining crawl exceeds available space.

- The [metadata qualification](benchmarks/metadata.md) adds paired raw and
  Parquet measurements for the three collections. The [sample](benchmarks/metadata-sample.json)
  exceeds the retired 100/60 B/row research hypotheses. [Installed coverage](benchmarks/metadata-installed.json)
  records the 12 historical legacy books shards; that worktree was retired
  after the 12 compact v3 `aarecords` segments verified coverage and search
  parity.

- P0 synthetic native-shard baseline is reproducible at 10k and 1M rows.
  [Measured evidence, scope and follow-ups](benchmarks/README.md) includes
  fixture distributions, exact goldens, component accounting, timings and
  four exploratory SQLite variants. No storage winner promoted.
- P1's local shard path has bounded record reads, an opt-in SQLite
  database-byte cap/free reserve, a checksum gate and no-copy publication
  with idempotent completed retries. The compressed input is preserved.
  The independently checksummed stdin path also imports forward-only gzip
  without staging any input file (qualified at one million synthetic rows).
- A P3 display-block spike demonstrated a potential 43–51% size reduction
  by component accounting, with material isolated display-read overhead.
  The subsequent 250k-row shadow search has complete ordered-result parity
  and measures 33–36% smaller actual files; 32-row lazy blocks are the
  next candidate, not a production backend.
- Direct 32-row construction eliminated the full intermediate metadata DB in a
  research-only 250k synthetic experiment: 100.28 MB to 40.04 MB sampled peak,
  identical ordered results, and rollback on an exhausted 8 MiB scratch mount.
  The compact format remained unpromoted in that experiment (160.9 B/row);
  fixed 100 B/row and related storage goals are now retired as engineering
  gates.
- Optional direct DOI stem factoring saved a further 1,114,112 bytes (2.78%)
  on the same 250k synthetic fixture without changing ordered hit results;
  the format remains research-only for that fixture, and the 100 B/row target
  is retired as an engineering gate.
- Fleet-pinned Buildlib development inputs restore on native Linux x86-64
  musl; the offline gate is green. Whole-repository strict lint/types and
  platform/fleet onboarding remain open; see [development](docs/development.md).
- Still open: a pinned lawfully redistributable sample, representative
  10M and macOS/APFS tests, true cold-disk and whole-filesystem limits,
  restartable in-progress segments, cross-shard format optimization and
  the final human download gate.

## Baseline and hypotheses

- README/GUIDE report 11,861,671 starter records, 1.71 GiB installed (~155 bytes/record), 4.5 GB input and ~11 GiB free during construction. This is a reported upstream result, not a newly reproduced measurement.
- GUIDE reports 24 native search-export shards totalling ~260 GB compressed; this is input size, not measured final database size. The larger metadata-only family is distinct. Do not conflate source rows, unique records, editions or works.
- build.py retains input files, creates books plus external-content FTS5 and hash index. native_aa.py already uses binary keys, external-content FTS5 detail=column/columnsize=0, a release dictionary, optional isal/orjson, immutable shard publication. It stores textual title/author/language/type/year, JSON fields and secondary DOI indexes; row-wise insertion and per-shard dictionaries are candidates to profile, not assumed bottlenecks.
- aa_sync.py currently retains compressed inputs, overlaps a transfer with a build, and uses fixed 15 GiB headroom plus extra allowance. Peak usage must include all inputs, outputs, temporary files, sidecars and concurrent jobs. Existing inputs may serve independent features; never delete user-owned inputs automatically.
- federation.py merges across catalogs and slices results; query fanout and deep offsets need profiling as shard count grows. aa_dois.py already has compressed blocks: inspect the reusable pattern before inventing a new codec.

## Budgets and gates

All sizes below use GiB (2^30 bytes); bytes/row use actual allocated artifact bytes including search indexes, dictionaries, manifests and required sidecars. Measure logical bytes too, but do not count sparse files or APFS clones as free compression.

| Metric | First gate | Ambitious gate |
|---|---:|---:|
| Starter installed (same records and field contract) | <= 1.25 GiB | <= 0.85 GiB |
| Starter build peak extra disk beyond initial state | <= 5 GiB | <= 2.5 GiB with streamable input |
| Temporary storage beyond installed/actively building output | <= 4 GiB for streamable inputs | <= 1 GiB |
| Peak RSS, ingest | <= 1 GiB | <= 512 MiB |
| Peak RSS, single search process | <= 512 MiB | <= 256 MiB |
| Warm interactive query p95, top 20 | <= 100 ms | <= 30 ms |
| Cold interactive query p95, top 20 | <= 500 ms | <= 200 ms |
| End-to-end build throughput, same host/fixture | >= 1.5x baseline | >= 3x baseline |

These operational objectives are not promises. The earlier large-catalog
storage gates (100/60/40/30 B per accepted source row and <=30/15 GiB
installed budgets) are retired as engineering objectives: actual structural
density is ~137 B/row for metadata-only compact v3 and a complete catalog is
realistically near ~225 GiB, with no measured lossless sub-50 GiB path.
Report measured size separately for books, journals and papers and all
retained optional fields; prioritize complete lossless coverage plus
full-scale search latency, durability and disk accounting. Columnar display
compression is the sole substantial remaining storage candidate and requires
representative end-to-end evidence without latency or fidelity regression.
If a source cannot be streamed, its largest required complete input is a hard
additional bound; refuse an impossible declared budget up front rather than
imply success. Never silently drop records or change search semantics to win
a benchmark. A separately labelled lean profile may omit optional fields;
preserve the baseline profile and quantify every omission.

## P0 — Establish a trustworthy measurement loop

- [ ] Pin baseline commit, SQLite/Python versions, hardware, filesystem and input manifests. Add deterministic synthetic fixtures (10k/1m/10m rows) plus pinned redistributable bibliographic metadata from e.g. Project Gutenberg, Open Library or Crossref subject to terms. Include multilingual titles, author variants, DOI collisions/duplicates, nulls, long lines and conflicting editions.
- [ ] Add a reproducible benchmark runner and JSON results; record elapsed/user/sys time, rows/sec, compressed input bytes read, allocated/logical bytes per component, peak RSS, peak allocated working bytes sampled throughout, write amplification where measurable, cold/warm p50/p95/p99 search and result counts. Isolate caches; report OS cache methodology rather than claiming to flush where not possible.
- [ ] Use SQLite dbstat (when available), page_count, freelist_count, EXPLAIN QUERY PLAN and profiling to attribute size/CPU to table payloads, secondary indexes, FTS segments, dictionaries, repeated strings, parsing and transaction work. Record input field histograms, cardinalities, entropy/compression samples and duplicate rates.
- [ ] Define a golden query suite covering exact identifiers, title, author, Unicode/diacritics, multi-token and broad queries, empty query, filters, pagination, deduplication and deterministic ordering. Preserve exact identifier matching and all distinct editions; compare normalized rows and candidate sets. For any deliberately revised ranking, report recall@20 and nDCG@20 with >=0.98 relative baseline as initial floor and explicit review.
- [ ] Run existing offline unittest suite; create a network-disabled fixture lane. Check in baseline report; no huge external downloads as CI prerequisites.

## P1 — Remove staging amplification (highest priority)

- [ ] Separate the metadata input reader from the database writer. Define a generic file/stream interface with bounded buffers, incremental source digest, byte/row counters, cancellation and explicit maximum record size. Support local files first; stream authorized inputs when their container/protocol permits. Never materialize decompressed JSONL on disk; reject or incrementally parse oversized JSON arrays instead of read-all.
- [ ] Add an explicit user-selected disk budget, workspace path, minimum free reserve, dry-run plan and per-job budget accounting. Include old installed data, new outputs, staging, journals, temporary sort/spill, and filesystem allocation overhead. Default to one active build, no speculative prefetch on constrained disks.
- [ ] For campaign-owned, explicitly disposable metadata inputs, add an opt-in cleanup policy after checksum verification, complete input decode, database/FTS integrity validation, durable publication and persisted receipt. Preserve user-supplied files. Crash between publish and cleanup must be recoverable without reimport or unintended deletion. Keep provenance, digest, row counts, schema version and publication status in receipt.
- [ ] For sources where independently consumable chunks are available, process one chunk at a time and publish sealed search segments. Otherwise document the minimum staging bound. Keep partial data quarantined and never advertise it as complete.
- [ ] Add preflight estimates calibrated to representative samples, periodic actual free-space checks, safe abort, bounded retry, stale-workspace inspection and resume. Test ENOSPC, truncation, corrupt gzip, digest mismatch, kill at every publication transition, duplicate runs and concurrent readers. fsync file and directory as appropriate to platform, and never replace a known-good catalog before validation. Document guarantees under power loss separately from process interruption.
- [ ] Acceptance: same starter coverage with measured peak improvement; prove a capped-filesystem build and repeated resume using fixtures. Report the precise prerequisites for any larger build; never require full source corpus staging.

## P2 — Extract the easy SQLite wins

- [ ] Compare page sizes (4/8/16/32 KiB), insertion order, prepared statements/executemany, bounded transaction batches in unpublished segments, FTS segment merge schedules and cache sizing. Build indexes at the appropriate stage rather than repeatedly rebuilding a growing catalog. Benchmark total peak size, not just final VACUUM output. Avoid full-size VACUUM or copy-and-swap by default.
- [ ] Audit redundant fields/indexes, normalize low-cardinality codes (language, format, type, year), dictionary-encode repeated authors and other strings only where savings exceed join/index overhead. Explore DOI prefix factoring and front coding with exact collision resolution. Keep original display text distinct from normalized search keys; no lossy identifier hashing.
- [ ] Compare current external-content FTS5 against detail=none only if supported query semantics remain equivalent; otherwise reject or expose an explicit restricted profile. Test prefix/phrase/column semantics and ranking; do not duplicate full text merely to maintain snippets. Keep portable built-in SQLite unless extensions show major gains.
- [ ] Investigate compressing non-search display payloads in independently decodable blocks, with zstd dictionaries and compact offsets; assess text duplication with FTS and random-access cost. Keep essential indexed fields accessible. Avoid one giant compressed blob and unnecessary decompression of non-results.
- [ ] Deliver a size breakdown and Pareto frontier per option; land isolated improvements with measurable benefits, regression tests and migrations or rebuild instructions.

## P3 — Succinct catalog and inverted-index spike (parallel after P0)

- [ ] Compare optimized SQLite with a read-only segment design: FST/front-coded term dictionary, sorted compact row IDs, delta/varint or Elias-Fano postings, optional Roaring for dense sets, block-compressed columnar display store, compact offset tables and exact-key lookup. Benchmark zstd vs lz4 where appropriate. Include dictionary, postings, offsets, metadata and all runtime dependencies in accounting.
- [ ] Evaluate existing libraries and formats first (SQLite, Tantivy, Apache Parquet, FST, PForDelta/SIMD integer codecs). A small Rust reader/builder is acceptable only after prototype demonstrates >=30% installed-size reduction against optimized SQLite at comparable search quality and no material query-latency regression, or a compelling measured throughput advantage at equal size. No blanket Rust rewrite.
- [ ] Immutable, versioned segments with deterministic content digests, bounds-checked decoding, independent validation, optional incremental replacement, portable little-endian format and explicit compatibility policy. mmap read-only where useful; account for resident pages and cap decompression caches.
- [ ] Prove exact lookup, Unicode parity, stable pagination, corruption handling, deterministic builds, and random-access display decoding; run fuzz/property tests for parsers. Keep reference SQLite backend and differential tests until parity.
- [ ] Select winner by published Pareto curves, not novelty. If no clear winner, ship P1/P2 and close spike with evidence.

## P4 — Federated search, update and distribution ergonomics

- [ ] Add a unified metadata-only query interface with per-segment coverage, version and provenance. Benchmark bounded top-k merge, query pruning only where correctness is established, stable tie-breakers and cursor pagination against existing offset behavior. Never confuse absent data with a verified negative result.
- [ ] Deduplicate byte-identical bibliographic records and repeated strings across segments only with exact verification; keep provenance/aliases and conflicting editions. Near-duplicate work clustering is optional and reversible, not record deletion. Measure cross-shard redundancy before paying compaction costs.
- [ ] Support a core bibliographic profile and explicitly separate optional extended metadata, local user annotations, and other independently installable catalogs. Report exactly what is searchable offline and what is missing.
- [ ] Package prebuilt, checksummed compact segments for lawfully redistributable metadata; validate licensing and source provenance before publishing any artifact. Install directly to final locations with bounded staging, atomic registration, no extra whole-catalog unpacked copy, and offline functionality. Test interrupted upgrades, rollback, read-only use and budget negotiation. Do not require proprietary extensions, external services, or online search for core functions.
- [ ] End-to-end qualification on macOS arm64 (APFS) and Linux; publish measured storage/throughput/latency matrix and reproducible commands. Release notes must distinguish fixture-scale measurements, extrapolations and genuinely full-scale verified results.

## Execution rules

P0 and P1 are immediate critical path. P2 can follow baseline component accounting; P3 is a bounded independent research lane; P4 follows format decision. Keep commits small, tests local and deterministic, report before/after numbers with raw machine-readable results. Do not spend large amounts on cloud compute or initiate bulk data acquisition without explicit approval. No changes to third-party content retrieval, access controls, or distribution of copyrighted works are in scope. Work only with metadata and fixtures that may lawfully be processed; publish only redistributable inputs/outputs. Respect source rate limits and terms.

Done means a user can select a budget, understand the coverage and estimated/actual footprint, install or build a useful offline catalog without a 260 GB staging requirement where inputs permit, resume safely after interruption, and reproduce the reported performance. Missing coverage and unmet gates must be explicit. Do not claim the campaign complete solely because a prototype fits on disk.

## References for the research lanes

- SQLite FTS5: https://sqlite.org/fts5.html (external content, detail, columnsize, segment merging).
- SQLite dbstat: https://sqlite.org/dbstat.html ; query planner: https://sqlite.org/queryplanner.html ; pragmas: https://sqlite.org/pragma.html.
- Apache Parquet encodings: https://parquet.apache.org/docs/file-format/data-pages/encodings/
- Zstandard: https://github.com/facebook/zstd
- FST: https://github.com/BurntSushi/fst ; Tantivy: https://github.com/quickwit-oss/tantivy
- Roaring bitmaps: https://roaringbitmap.org/
- Lemire and Boytsov, Decoding billions of integers per second through vectorization (2015): https://arxiv.org/abs/1209.2137
- Pibiri and Venturini, Techniques for Inverted Index Compression (2021): https://arxiv.org/abs/1908.10598

References are starting points, not endorsements or claims that their approaches meet the targets. Benchmark them against actual metadata distribution.
