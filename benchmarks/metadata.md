# February 2026 metadata qualification

## Decision

The [installed slice](metadata-slice.json) uses the measured 32-row zlib
blocks in SQLite alongside exact keys and FTS5. Three 10k prefixes occupy
20.55 MiB logical and 21.875 MiB allocated. The 642.1 GiB remaining projection
uses the larger of allocated and logical bytes per family, rounded up after
scaling to its remaining source lines. It supersedes the experimental
component sum for admission. Recheck free space with the [slice commands](../GUIDE.md#offline-metadata-slice).
Run `PYTHONPATH=. .venv/bin/python benchmarks/qualify_metadata.py` to
recheck stored claims, compare raw display rows, compare both directions
of the FTS term, row and column sets and exercise federated pagination.

Keep the installed native catalog. Reject the 55-column projection as a sole
core input. Reject promotion of the current display and postings combination.
The measured component sum exceeds the retired 100/60 B/row research
hypotheses even before allowing for receipts and old generations. These
decisions apply to the tested inputs and layouts.

[Installed receipt](metadata-installed.json) covers 12 SQLite files in the
density worktree. The 63,632,048 items occupy 17,040,023,552 logical bytes
and 17,070,075,904 allocated bytes. Each file passed SQLite integrity, row
count reconciliation and one exact record lookup. Stored compressed digests
and counts matched the 12 pinned books shards. Original gzip files were
absent, so this checks declarations, without rehashing historical inputs.
All four historical query probes returned zero. They provide no positive
text-search or latency evidence. The legacy importer discards repeated IDs
and lacks a source-line ledger. Its matched counts cannot certify core fidelity.

## Source and field contract

[Source pins](../metadata_source.json) identify the
[raw edition](https://huggingface.co/datasets/maurienne-ai/annas_archive_index_2026-02-08_raw/tree/b0c1c658522ef714c50dab83e27ccd2ea2df8df3)
and [projection](https://huggingface.co/datasets/maurienne-ai/annas_archive_index_2026-02-08_parquet/tree/1a851ce62f70c4f3193689efd18176f191c09670).
Both contributor licenses are MITNC-1.0. The cards reserve underlying
third-party terms. The owner cleared this local campaign. No source records
are distributed here. The separate 2022 starter, Gutenberg, arXiv and other
provider indexes contribute zero to this snapshot ledger.

The raw manifest and Parquet manifest each match their SHA256SUMS listings.
Every Parquet part points to the same raw digest and contiguous inclusive
line range within one of 36 original shards. The 334 parts represent the same
1,527,812,492 source lines. Schema hashes cover the publisher's guides.
Manifest consistency alone cannot verify the remaining data files.

| Raw family | Core sample | Legacy native | Projection limitation |
|---|---|---|---|
| Envelope | Snapshot, collection, zero-based shard, one-based physical line, matching outer and inner ID | ID and shard declaration | Coordinates retained |
| Title, author, publisher, year, edition, content type | Selected, additional and search fields kept separately, including null, empty and nonnumeric values | Selected title, author, year and type | Search fallback can erase original distinctions |
| Languages | Source, likely, detected and search codes | Joined preferred codes | Combines candidates |
| Identifier claims | All unified schemes except listed technical fields, plus search DOI and ISBN-13 lists | ID and DOI index | Omits provider schemes |
| Descriptions, subjects, classifications, holdings | Extended only | Omitted | Selected fields |
| Original JSON, provider objects and technical fields | Raw only | Partial transport references | Omitted or transformed |

The sample excludes aacid, filepath, server_path, ipfs_cid, crc32, sha1,
sha256 and the oclc_library, oclc_library_code and oclc_library_name holdings
fields from bibliographic search. Record IDs are separate from scheme keys.
Only DOI lookup strips outer whitespace and lowercases. Display retains
repeats and original spelling. A repeated exact key on one row gets one
posting. Different source lines remain distinct even for identical IDs.
Coordinates are implicit in contiguous block order and the sample receipt.
No alias substitution or row skipping is allowed. A malformed, oversized or
misaligned row fails the experiment. Extended and raw are retention
specifications only.

## Paired sample and storage

[Receipt](metadata-sample.json) covers the first 10,000 lines of shard zero
per family, a convenience sample with source-order bias. Whole projected
parts passed SHA-256 and coordinate checks on 14,450,688 rows. Raw gzip
prefixes have independent local digests. The complete raw shards were
not verified. All 30,000 paired IDs and selected title, author, publisher,
year and edition strings matched after fallback and treating missing text
as empty. Distinct nonempty unified/search claims absent from projected
lists, excluding the redundant source ID, totalled 33,529 in 7,065 books
and 26,583 in 9,924 journal rows. Examples include openlib_source_record
and lgli_scimag_id. The metadata-only prefix had zero such omissions.

| Bytes per sampled row | Books | Journals | Metadata only |
|---|---:|---:|---:|
| Direct zlib 32 + SQLite exact and FTS5, logical | 855.0 | 869.4 | 385.5 |
| Same files, allocated on APFS | 980.6 | 913.8 | 533.7 |
| Zstandard 128 display including offsets | 253.5 | 267.7 | 140.4 |
| Front-coded exact keys with directory, Zstandard | 126.2 | 117.4 | 18.3 |
| Estimated combined with SQLite schema and FTS pages | 449.0 | 485.8 | 236.5 |

The last row adds live dbstat pages excluding claims, display bytes and
compressed postings with a first-key directory every 256 entries. Each
posting stores a prefix length, suffix length and source line. Every key
and display block round-tripped. This is component accounting without an
integrated lookup measurement, free pages, receipts or allocation overhead.
Weighting by published counts gives 371.3 GiB versus 238 GiB available at
preflight. This extrapolation is neither a lower bound nor an installation
estimate for other layouts. Even the smallest sampled display exceeds
100 B/row. One paired run peaked at 145.25 MiB RSS on macOS arm64.
The busy host precludes absolute latency claims.

## Reproduction

Use the repository Python 3.15.1 environment and README DuckDB 2.0.1.
Set TMPDIR to the absolute repo-local .work/tmp directory. From each pinned
tree obtain manifest.json as raw-manifest.json or parquet-manifest.json
in that directory. Check SHA-256 against the source pins before regenerating.
For each collection C, save bytes 0 through raw_prefix_bytes minus one
of data/C/C__0.json.gz as C.prefix and the entire data/C/part-00-0000.parquet
as C.parquet. All six input digests are enforced. Allow 4 GiB for this sample.

```sh
cat .work/tmp/raw-manifest.json .work/tmp/parquet-manifest.json | jaq -s -f benchmarks/metadata-source.jaq | diff - metadata_source.json
PYTHONPATH=. .venv/bin/python benchmarks/metadata_sample.py
.venv/bin/python qualify_catalog.py --root ../swarmholler-density-p0-p1 --require aarecords --output .work/tmp/verified.json
```

Repeat --require for each required family. Without it the verifier checks
installed segments only. Inventory reports declarations without scanning item
tables. A missing collection means that a negative search is inconclusive.

## Searchable compact shadow

[Three-layout receipt](metadata-compact.json) for the same 30,000 installed
rows on macOS arm64/APFS. All sizes include SQLite pages, dictionaries and
the segment header. The full crawl remains paused.

| Display rows / keys per index block | Logical MiB | Allocated MiB | Remaining GiB projected | Query CPU ratio, median (range) |
|---|---:|---:|---:|---:|
| Reference | 20.55 | 21.88 | 642.1 | 1 |
| 32 / 128 | 8.27 | 8.28 | 258.3 | 1.16 (1.07–1.28) |
| 64 / 256 | 7.63 | 7.63 | 232.6 | 1.37 (1.29–1.44) |
| 128 / 512 | 7.18 | 7.18 | 218.3 | 1.77 (1.72–1.84) |

Keep 32 / 128 for offline experiments. It has the lowest observed CPU
overhead and saves 62% of allocated bytes. Each larger layout saves space
at a higher query cost. Busy host, six alternating pairs per layout.
A pair covers the same 18 top-20 requests including misses, pagination,
Unicode, field filters, prefixes and exact claims. The measurement includes
opening databases, normalization, index lookup and rendering complete hit
objects. All ordered results matched. The 32-row CPU effect is within the
observed spread. The larger two show a regression. Absolute latency and
cold reads remain unqualified. Profiling found decompression, SQLite calls
and decoding broad posting lists dominate. Larger blocks decode more bytes
per isolated result.

The installer for this experiment reads verified SQLite prefixes. Each
family gets a 64 KiB Zstandard dictionary trained on every third factored
row in that family. With 32-row blocks this saves 929,511 bytes across
the sample after charging all dictionaries. Matching display and search
fields share a value only after equality checks. Exceptions retain the
original JSON. Each sorted UTF-8 key maps to positive row gaps and bit flags
for title and author or source ID, aarecord_id and other claims. The SQLite
directory indexes each compressed block by its last key. Prefix searches
follow successive blocks. Full key comparison resolves exact hits.

Verification compares every decoded field and independently removes each
reconstructed posting from the reference set. All 235,293 exact and 365,908
text postings matched. Rebuilding the retained layout produced identical
SHA-256 digests for all three files. Peak process RSS across the sweep was
128 MiB. Each build reserves 20 GiB plus room for a 64 MiB segment and
a vacuum copy. Compaction repacks the database into 1 KiB pages.

The projections use each family's measured allocated or logical bytes,
whichever is larger, scaled to remaining lines. At 294.6 GiB free the
32-row layout would leave about 16 GiB above the reserve and staging
allowance. The stratified sample below lowers the projected remaining
crawl to 246.0 GiB. This is sensitive to source order, dictionary reuse
and query fanout. No full shard has been converted. The earlier shadow
builder held a 10k prefix and one inverted index in memory and required
the reference databases; the direct bounded builder below removes those
limits for full shards. Latency and full-shard qualification remain before
using the estimate as a guarantee rather than a forecast. The live slice
catalog and its space check remain unchanged.

From the primary checkout with the [slice installed](../GUIDE.md#offline-metadata-slice)
and Python 3.15.1, run the following. The first command retains the 32-row
shadow in metadata-compact-v2, compares digests on repeat, and discards the
two larger-block trials after measurement. It never downloads records.

```sh
.venv/bin/python -m benchmarks.qualify_compact
.venv/bin/python -c 'from benchmarks.qualify_compact import ROOT, compact; print(compact.search(ROOT, "oclc:22366642", limit=1))'
```

## Direct full-shard builder

[metadata_compact.py](../metadata_compact.py) builds schema v3 segments
directly from a forward-only gzip stream without a reference SQLite
database or a decompressed input file. It authenticates the compressed
SHA-256 and row count, trains a bounded display dictionary, writes zstd
display blocks, spools sorted posting runs through a bounded memory buffer,
merges them into size-bounded chunks with split large posting lists, and
publishes atomically with 1 KiB SQLite pages. A replay verifies the existing
segment without reading its input. The old v2 prefix files remain readable
for comparison.

[metadata_sync.py](../metadata_sync.py) and the
[full catalog guide](../GUIDE.md#full-metadata-catalog) expose status,
space admission, streaming download/build, and search for the 36 pinned
raw shards. Admission budgets the 246.0 GiB forecast, a 20 GiB reserve, an
8 GiB scratch allowance and a staging allowance equal to the remaining bytes
of the largest missing compressed shard; each shard has a SQLite byte cap
and the scratch directory is charged against its limit. Downloads build
directly from the compressed stream while teeing one staged shard at a time,
resume dropped transfers with HTTP range requests without restarting the
build, retry transient failures with backoff and leave a staged prefix or
completed stage in place if the build fails; the stage is removed after
atomic publication and checksum-verified before use. `--workers N` runs
independent shards in child processes. Admission reserves projected outputs
scaled from installed-segment measurements plus a 2% buffer (crediting
scratch and in-progress build output already on disk), a 20 GiB reserve,
remaining per-worker scratch growth and the remaining staged bytes of active
workers plus the candidate shard; small shards can run several concurrently,
while large shards that cannot fit together run sequentially. A live disk floor pauses and
requeues the newest worker with its staged prefix preserved if free space
drops below it. The 10k
reference builds
peaked at 0.48–1.25
MiB of compressed posting-run scratch per sample; the metadata-only sample
peaked at 0.48 MiB, extrapolating to roughly 5.4 GiB at full shard scale
before merge overhead. The first full shard, `aarecords__0` (5,303,492 rows,
13.1 GiB compressed), completed under the 8 GiB scratch cap and published a
1.50 GiB logical (1.52 GiB allocated) segment versus a 1.71 GiB forecast,
11.3% smaller. All 12 `aarecords` shards are now installed at 63,632,048 rows
and 17.29 GiB allocated. Their per-shard SHA-256 prefixes and row counts
match the pinned manifest and historical legacy receipt; sampled full-result
title/author/year sets and exact identifier lookup matched the legacy search
before the legacy worktree was retired. The 24 journals and metadata-only
shards remain open.

Production builds use zstd level 9 and 1024-key chunk frames, capped at
4 MiB decoded, with a single large posting list split into ordered parts.
On the 10k-row sample fixtures this lowered segment size 12–14% relative to
128-key frames and roughly halved build time relative to level 15 in
same-session busy-host measurements. A 10,050-row streaming segment matched
the SQLite reference across pagination, Unicode, exact claims, prefix
queries and a split-posting case; rebuilding the same stream produced
identical segment bytes. Full-shard latency, cold reads, Linux musl and
interruption-at-scale checks remain open.

## Stratified shard sample

[Thirty-six-shard receipt](metadata-strata.json) extends the 32-row layout
to 10,000 rows from each original shard, 120,000 rows per family and
360,000 rows total. Shard zero reuses the installed prefixes. The other
33 truncated gzip prefixes are pinned in
[strata_source.json](strata_source.json). Each prefix is authenticated
against its whole-file digest before the first 10,000 lines are decoded.
[qualify_strata.py](qualify_strata.py) installs a fresh SQLite reference
prefix for every shard, builds the compact candidate, verifies every
display row and reconstructs every exact and text posting, then compares
the same 20 ordered top-20 requests across all 36 segments, including
pagination and Unicode cases. All 360,000 display rows, 2,806,046 exact
postings and 4,336,039 text postings verified, and every query matched the
reference.

| Family | Sample allocated MiB | Allocated bytes per row | Remaining GiB projected |
|---|---:|---:|---:|
| aarecords | 39.34 | 343.8 | 20.37 |
| aarecords_journals | 41.15 | 359.6 | 32.04 |
| aarecords_metadata | 17.38 | 151.9 | 193.59 |
| Total | 97.88 | 285.1 | 246.00 |

The largest and smallest per-shard compact files were 3.45 and 1.36 MiB
allocated; per-family sizes varied little across shards. Projecting each
sampled shard to its remaining published rows, excluding the 30,000
installed shard-zero rows, gives 246.0 GiB remaining. At 296.3 GiB free
during the receipt this leaves 30.2 GiB above the 20 GiB reserve and
64 MiB staging allowance. The sample still reads only the first 10,000
lines of each shard, so it does not cover deeper source order, full-shard
dictionary amortization, conversion scratch at scale, or latency and cold
reads. No full shard has been converted and the live admission check
remains unchanged.

For shards 1–11, capture compressed byte ranges from the raw revision as
`.work/tmp/strata/COLLECTION__SHARD.prefix`: the first 32 MiB for
aarecords, 12 MiB for aarecords_journals and 7 MiB for aarecords_metadata.
The script checks each whole-file digest against
[strata_source.json](strata_source.json) for those shards and the
installed prefix pins for shard zero before decoding. These pins cover
only the captured prefix bytes, not the full shards in
[metadata_source.json](../metadata_source.json).

```sh
.venv/bin/python -m benchmarks.qualify_strata
```
