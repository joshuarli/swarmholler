# Campaign: Metadata Completeness and Succinct Catalog

Status: 27 of 36 full raw shards installed as of December 31, 2026: all 12
`aarecords` shards (63,632,048 rows, 17.29 GiB allocated), all 12
`aarecords_journals` shards (95,689,475 rows, 25.82 GiB allocated), and 3
`aarecords_metadata` shards (`__0`-`__2`, 342,116,831 rows). `aarecords`
coverage matches the pinned manifest and legacy receipt and passed sampled
search parity before the legacy worktree was retired. The remaining nine
metadata-only shards are being ingested by disk-admitted workers; `__3` and
`__4` are in progress from preserved staged files. The owner cleared local
processing, transfer and compute. [Density](CAMPAIGN.md) shares the storage
work; structural density findings retired fixed byte-per-row targets as
engineering gates (see M3). [Metadata Continuity](CAMPAIGN-CONTINUITY.md)
plans append-only updates after this base snapshot is preserved.
Scope remains bibliographic metadata only, excluding payload acquisition,
access-control bypass and retrieval or transport changes.

## Execution checkpoint

- [Compact shadow](benchmarks/metadata.md#searchable-compact-shadow)
  and [measurements](benchmarks/metadata-compact.json) cover the same three
  prefixes. Shared dictionaries and gap-coded indexes retain all fields
  and postings in 8.28 MiB allocated at 32 rows per display block. The
  258.3 GiB remaining projection fits the sample host on paper. Source
  order bias, conversion scratch at scale and query latency still preclude
  substituting it for the active admission check.
- [Stratified shard sample](benchmarks/metadata.md#stratified-shard-sample)
  and [receipt](benchmarks/metadata-strata.json) extend the 32-row layout
  to 10,000 rows from each of 36 shards, 360,000 total. All display rows,
  2,806,046 exact postings, 4,336,039 text postings and 20 ordered searches
  matched the reference. The sample occupies 97.88 MiB allocated and
  projects 246.0 GiB remaining, leaving 30.2 GiB above the 20 GiB reserve
  and staging at 296.3 GiB free. Prefix-only sampling and latency
  qualification still preclude admission.
- [Direct full-shard builder](benchmarks/metadata.md#direct-full-shard-builder)
  and the [full download guide](GUIDE.md#full-metadata-catalog) implement
  schema v3 compact segments from forward-only gzip streams, with pinned
  checksum and row checks, bounded posting-run scratch, split large postings
  and atomic publication. `metadata_sync.py` checks projected space, stages
  one raw shard at a time with range-resumable downloads, retries transient
  failures, retains a completed stage across build failures, resumes
  completed segments and searches the installed catalog. `--workers N` adds
  bounded concurrent shards with calibrated staged-byte admission, a live
  disk-floor guard and resumable interruption. The first full shard, `aarecords__0`
  (5,303,492 rows), published a 1.50 GiB logical / 1.52 GiB allocated
  segment versus a 1.71 GiB forecast under the 8 GiB scratch cap. All 12
  `aarecords` shards (63,632,048 rows, 17.29 GiB allocated) and all 12
  `aarecords_journals` shards (95,689,475 rows, 25.82 GiB allocated) are
  installed; three metadata-only shards (342,116,831 rows) are installed.
  Nine metadata-only shards remain. Full-scale search latency, durability,
  disk accounting and remaining coverage checks are still required before
  promotion.
- [Structural density measurement](benchmarks/metadata-density.md) on pinned
  samples and two full metadata-only shards measured compact v3 at ~136.5
  B/row sample / ~137.0 B/row full shards, with postings already within ~4%
  of their empirical floor and row/search tuples nearly unique. Fixed
  30-60 B/row targets and the sub-50 GiB full-corpus ambition have no measured
  lossless path and are retired as engineering gates. Columnar display
  compression is the sole substantial remaining storage-optimization
  candidate, subject to representative end-to-end qualification.
- [Vertical slice](benchmarks/metadata-slice.json) and [usage](GUIDE.md#offline-metadata-slice)
  cover three independently sealed prefixes in the primary checkout. Replaying
  install verified every exact posting and preserved all three files. Fresh
  raw comparison matched every display row and all title and author postings.
  The measured SQLite layout projects another 642.1 GiB with 290.1 GiB free.
  Run `python3 metadata_core.py check-space` before extending the crawl.
  A passing space check alone does not qualify a larger layout.

- [Source pins](metadata_source.json) reconcile all 36 original shards and
  334 projected parts. [Installed coverage](benchmarks/metadata-installed.json)
  records the historical legacy books install, retired after the 12 compact
  v3 `aarecords` shards verified against the same pinned rows and checksums.
- [Field matrix, measurements and reproduction](benchmarks/metadata.md)
  and [paired sample](benchmarks/metadata-sample.json) cover all three families.
  Projection loses identifier claims. The earlier component sums
  project to 371 GiB on a host with 238 GiB free. The legacy catalog was
  retired after the 12 `aarecords` v3 segments verified coverage and search
  parity.
- M0–M1 remain open for full raw checksums and production row accounting;
  the stratified 10,000-per-shard sample and direct bounded builder are in
  place. M2–M3 need a promoted layout and differential, durability, latency
  and cross-platform qualification. M4 integration is limited to the three
  prefixes and the new full-catalog path. No additional approval is needed
  for local work.

## North star

Every eligible bibliographic source row accounted for, searchable offline in an extremely compact, random-access, immutable catalog. Separate logical completeness from physical duplication: share identical strings and records but preserve original identities, provenance, conflicting claims and distinct editions. Completeness is relative to an explicit source snapshot/profile, not every publication ever made or availability of a corresponding file.

Reference candidate: February 8, 2026 Elasticsearch snapshot, independently preserved in [raw NDJSON](https://huggingface.co/datasets/maurienne-ai/annas_archive_index_2026-02-08_raw) and [55-column Parquet](https://huggingface.co/datasets/maurienne-ai/annas_archive_index_2026-02-08_parquet). Publisher-reported, not locally verified:

| Collection | Original shards | Source rows | Parquet parts |
|---|---:|---:|---:|
| aarecords | 12 | 63,632,048 | 58 |
| aarecords_journals | 12 | 95,689,475 | 36 |
| aarecords_metadata | 12 | 1,368,490,969 | 240 |
| Total | 36 | 1,527,812,492 | 334 |

Parquet is ~309 GB compressed versus ~918 GB for raw; the 24 file/journal shards account for ~78 GB of Parquet. Source coordinates and checksums are documented; Parquet is a projection, not a lossless raw copy. Auxiliary tables and later revisions are outside these counts. Do not double count alternate encodings, source rows, or duplicate viewer configurations. ManyArchives / Many Copies remains an unqualified candidate: verify its identity, metadata schema, snapshot, manifest, coverage and rights before considering it as a supplemental source. No evidence that its entire corpus is available or equivalent.

## M0 — Coverage contract and source qualification (critical path)

- [ ] Inspect current source pins, native_aa.py, aa_sync.py, federation.py, inventory.py, catalog_types.py and build.py. Record actual installed coverage separately from documented source totals. Establish immutable revision and manifest digest for each eligible source, with schema fingerprint, expected counts, partition checksums, coordinates, rights and terms decision. Review contributor license and underlying third-party metadata terms separately; block sources whose use is not established. Keep engineering moving with redistributable/open or synthetic fixtures.
- [ ] Define profiles: core searchable bibliographic records; separately installable extended bibliographic columns; optional raw fidelity where permitted. Define exact field contract before optimizing. Core retains original display title, authors, year including nonnumeric raw values, language, publisher, edition, document type, source identity and all available bibliographic identifier claims (DOI, ISBN variants, ISSN, OCLC, PMID, LCCN, Open Library and other namespaced IDs). Preserve original variants and conflicting claims in core or explicitly documented extension; never silently substitute a scalar first value for an identifier list. Separate normalization from original display. Extended includes subjects, classifications, alternate descriptive text and other allowed fields. Publish a loss/retention matrix versus raw input; do not call a projection lossless.
- [ ] Use source snapshot + collection + original shard + source line/record ID as provenance; validate uniqueness and raw/normalized correspondence. For each partition reconcile expected, decoded, accepted, exact aliases, quarantined and rejected rows; categories disjoint; decoded = accepted + aliases + quarantined + rejected. Keep reason codes and exact verification of alias targets. A quarantined or rejected row is not a searchable record. Completion requires zero unexplained rows, verified all eligible records accessible, and explicit exceptions. Build coverage receipts and inventory status for uninstalled, partial, verified, blocked and superseded sources.
- [ ] Compare raw and projected representations on lawfully usable paired samples and reconcile known field omissions. Investigate auxiliary bibliographic metadata, newer snapshots and sources such as Crossref, OpenAlex, Open Library, arXiv and Gutenberg as separate lanes subject to terms. Avoid counting a catalog hit as evidence of available payload.

## M1 — Bounded import and representative corpus (parallel after contract)

- [ ] Extend common typed bibliographic adapter to all three collection families, including metadata-only IDs. Maintain source namespace and preserve multiple identifier values. Evaluate projected Parquet batch reader (existing DuckDB dependency) against raw NDJSON reference; avoid materializing decompressed JSON or full input DB. Test null/empty distinctions, Unicode, conflicting editions, repeated and unique identifiers, malformed/oversized rows and out-of-order partitions.
- [ ] Reuse merged P1 stream/checksum/no-copy publication and disk accounting; no duplicate ingestion framework. Budget input, output, scratch, sorting, dictionaries, old generations and reserve. Independently sealed resumable partitions; no speculative prefetch under a tight cap. Never delete user input. Campaign-owned input cleanup is explicit opt-in only after durable publication and receipt.
- [ ] Extend benchmark harness to deterministic 10k/1M/10M rows and a pinned rights-cleared representative sample of each family. Measure length, entropy, field cardinality, exact tuple duplication, identifier namespace distributions, text token frequencies, cross-shard duplicate rates and realistic multilingual/long-tail queries. Record all inputs, code revision, CPU/OS/filesystem, versions and raw JSON measurements. No full-scale download or production-ratio claims from synthetic tests.

## M2 — Succinct format: one coordinated P2/P3 program

Continue the merged direct 32-row compressed-block candidate, not a fresh rewrite. PR #1 checkpoint reports 160.9 B/row at 250k synthetic rows before optional DOI stem factoring (another 2.78% reduction), 33–36% smaller shadow-search files and identical ordered hits; these are promising but not representative of the billion-row corpus. See [benchmarks](benchmarks/README.md). Do not promote without measured comparison.

Density measurement retired posting-index rewrites and speculative
cross-shard tuple/string deduplication as priorities: postings are already
within ~4% of their empirical floor, distinct tuples are nearly unique, and
shared-value dictionaries saved little beyond column compression. Compact v3
remains the production ingestion layout. The only substantial remaining
storage candidate is columnar display compression, and only if representative
end-to-end measurements show meaningful savings without compromising
random-access latency or metadata fidelity. Do not migrate existing segments
without compelling measured evidence and a disk-bounded migration path.

Prescriptive candidate (format decisions remain benchmark-gated):

- [ ] Immutable, versioned little-endian segments, initially sweep 1–4M rows; typed section directory with lengths, digests, codec IDs, profile/schema and source receipts. Read-only mmap for indexes where useful; bounded decompression cache. No whole-segment decode for a top-20 result. Use deterministic layouts; reject unsupported versions, invalid bounds, corrupt blocks, integer overflow, truncated files, invalid UTF-8 and excessive decoded size. Independent section checks and manifest digest.
- [ ] Separate display, identifiers, provenance and search postings. Measure current 32-row lazy display blocks versus 16/64/128 rows and byte-sized blocks. Compare zstd levels/dictionaries, front-coded string tables with restart points, dictionary-coded repeated strings/author tuples, bit-packed low-cardinality columns, sparse null maps and delta-varint offsets. Reuse exact strings/tuples only after byte equality. Preserve lossless decoding for each profile. Prefer adaptive encodings based on actual cardinality; no compression that discards meaningful variants.
- [ ] Use exact namespaced ID lookups: compare sorted front-coded/FST dictionary, prefix/stem factoring, packed numeric suffixes where reversible, and candidate fingerprint with full-key verification. Measure existing DOI stem factoring and aa_dois.py block patterns first. Never use a truncated hash as definitive identity. Preserve all aliases and one-to-many claims.
- [x] Do not rewrite the posting index: measured compact v3 text/exact postings are ~35.25 B/row combinatorial floor versus ~36.81 B/row actual (~4% gap). Revisit only if a representative end-to-end benchmark shows compelling savings while preserving phrase/prefix/column semantics, Unicode behavior, pagination and exact matching.
- [x] Do not pursue speculative cross-shard tuple/string deduplication or migrate existing segments: sampled rows/search tuples are nearly unique and shared-value dictionaries yielded limited benefit. Any compaction remains optional, budgeted and recoverable, with exact verification and provenance preservation.
- [ ] Compare total installed bytes and peak working bytes against optimized SQLite and projected Parquet + equivalent search index. Include every mandatory index, dictionary, offset table, receipt and filesystem overhead; report actual allocated and logical bytes. A minimal Rust reader/builder is acceptable only under the existing P3 promotion criteria (>=30% total reduction against optimized SQLite at comparable search quality/latency or compelling measured equal-size throughput advantage). Keep reference Python/SQLite and differential tests until parity. No separate second compact-format implementation.

## M3 — Budget ladder and qualification

The 100/60/40/30 B/row table below is retained only as historical research
reference, not active engineering gates. Denominator is accepted source rows
with exact aliases accounted for; also report physical unique rows and bytes
by component/profile. At reported snapshot cardinality:

| Core all-in bytes/source row (retired hypothesis) | 159.3M general + journal | 1.528B full snapshot |
|---:|---:|---:|
| 100 | 14.8 GiB | 142.3 GiB |
| 60 | 8.9 GiB | 85.4 GiB |
| 40 | 5.9 GiB | 56.9 GiB |
| 30 | 4.5 GiB | 42.7 GiB |

- [x] Accept measured structural density and retire fixed 30-60 B/row targets
  (and the 40 B stretch / 30 B research variants) as unsupported research
  hypotheses rather than engineering gates. Sub-50 GiB full-corpus has no
  demonstrated lossless path; measured compact v3 projects a realistic
  complete catalog near 225 GiB including general files and journals.
  Prioritize completing and qualifying the entire corpus: coverage accounting,
  full-scale search latency, durability, disk consumption and exact metadata
  fidelity. Keep columnar display compression as the sole substantial
  remaining storage candidate; pursue it only if representative end-to-end
  measurements demonstrate meaningful savings without compromising
  random-access latency or fidelity. Quantify separate extended/raw profile
  cost and do not silently remove fields/records to reach a size.
- [ ] Target warm p95 top-20 <=100 ms (stretch <=30 ms), genuine cold p95 <=500 ms (stretch <=200 ms), bounded ingest RSS <=1 GiB (stretch 512 MiB), search <=512 MiB (stretch 256 MiB), scratch beyond actively building output <=4 GiB (stretch <=1 GiB where source permits). Reuse P0 golden queries and benchmark protocol. Report p50/p95/p99, row rates and peak allocated disk; include shard fanout, cold starts and real macOS arm64/APFS and Linux musl qualification. Separate fixture measurements, extrapolation and actual full build.
- [ ] Differential exact identifier, title/author, original field round-trip, all aliases, Unicode, edition/variant, null, broad query, stable pagination and deterministic ordering tests. Match baseline ordered results where semantics unchanged; for explicit ranking changes require existing recall/nDCG gates. Fault-inject corruption, truncation, ENOSPC, kill/resume and concurrent readers. Fuzz format decoder; deterministic byte-for-byte rebuild tests.
- [ ] Publish Pareto report and select encoding by evidence. Do not promote a denser but materially worse search path or exceed a declared disk budget silently. Fixed byte/row research hypotheses are not gates: retain the smallest validated lossless profile and document measured footprint, latency and lower-bound components.

## M4 — Installation, federation, updates and closure

- [ ] Integrate selected representation with existing federation and inventory; bounded top-k merge and stable cursor, avoid opening every segment for exact lookup when routing metadata permits. Explicit coverage and unavailable vs negative search distinction.
- [ ] Package independently verified read-only segments where redistribution rights allow, otherwise local reproducible build path. Install directly to final storage, with bounded scratch, atomic registration and rollback. Core works with zero network; optional extended profiles can be added without rebuilding core.
- [ ] Report partition manifest and completeness ledger, field coverage, exact accepted/alias/reject totals, checksums, storage/RSS/latency and update policy. Owner approval required before any bulk external transfer, major compute cost or publication. Qualify a bounded representative build first, then explicit per-collection rollout and verify final counts. Missing rights/availability or full-scale qualification remains a blocker, not a passed gate.

## Execution order

M0 and representative fixture work first; parallel lanes for common adapter/coverage (M1), existing density candidate measurement (M2), and validation design (M3). M2 must use M0 field contract; M4 follows measured promotion. Keep small commits and update both campaign checkpoints with linked machine-readable evidence. No speculative parallel storage rewrites. Completion means qualified full eligible snapshot for declared profile, actual verified counts and measured footprint, not merely source discovery or a synthetic size extrapolation.
