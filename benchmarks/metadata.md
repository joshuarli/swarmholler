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
The storage gate fails even before allowing for receipts and old generations.
These decisions apply to the tested inputs and layouts.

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
