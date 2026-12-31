# `aarecords_metadata` storage density measurement

[Receipt](metadata-density.json) from
[measure_metadata_density.py](measure_metadata_density.py). This is a
measurement-only lane: no production ingestion or format code changed, no
network access, and no full-shard rewrite. Primary-checkout inputs were read
only.

**Campaign decision:** these measurements retired fixed 30-60 B/row targets
(and the sub-50 GiB full-corpus ambition) as engineering gates. Compact v3
remains the production layout. Columnar display compression is the sole
substantial remaining storage-optimization candidate, pursued only if
representative end-to-end measurements show meaningful savings without
compromising random-access latency or metadata fidelity; posting-index
rewrites, speculative cross-shard deduplication and existing-segment
migration are not priorities without compelling measured evidence.

## Inputs and reproduction

- Balanced sample: 12 shards x first 10,000 rows = 120,000 rows. Shard 0 uses
  the installed reference `metadata_core.aarecords_metadata.db`; shards 1-11
  use `.work/tmp/strata/aarecords_metadata__SHARD.db` with the pinned prefix
  digests in [strata_source.json](strata_source.json).
- The provided `.work/tmp/strata/*.compact.db` files are schema v2 (128-key
  frames, no `part` column). The v3 benchmark therefore rebuilt compact v3
  samples from the reference rows with the current `metadata_compact.build`
  into worktree scratch (`.work/tmp/density-v3`, ignored by Git), verified
  their headers, and recorded the SHA-256 digests in the receipt.
- Deep full-shard checks sampled 128 evenly spaced display blocks per full
  shard 0/1 (4,092 + 4,068 rows), read-only `chunks` length/count aggregates
  and 16 evenly spaced chunk frames per kind per shard. No full display or
  chunk BLOB scan was performed.
- Exact run (worktree, pinned Python 3.15.1 / SQLite 3.53.1 / zstd 1.5.7):

```sh
cd <checkout>
TMPDIR=$PWD/.work/tmp PYTHONPATH=. .venv/bin/python \
  benchmarks/measure_metadata_density.py \
  --strata-root /Users/josh/repos/swarmholler/.work/tmp/strata \
  --shard0-reference /Users/josh/repos/swarmholler/metadata_core.aarecords_metadata.db \
  --full-dir /Users/josh/repos/swarmholler/metadata-full \
  --output benchmarks/metadata-density.json
```

## Compact v3 measured components

Sample totals (120,000 rows, schema v3, 1 KiB pages; logical file bytes):

| Component | Bytes | Bytes/row | Share |
|---|---:|---:|---:|
| Display frames (32-row zstd blocks) | 9,460,038 | 78.83 | 57.8% |
| Trained display dictionary | 786,432 | 6.55 | 4.8% |
| Text chunk frames | 4,407,073 | 36.73 | 26.9% |
| Exact chunk frames | 683,531 | 5.70 | 4.2% |
| Chunk high-key directory | 5,463 | 0.05 | 0.0% |
| Residual SQLite/schema/pages | 1,034,295 | 8.62 | 6.3% |
| **Logical file total** | **16,376,832** | **136.47** | **100%** |

The residual is `file - logical components` and is fully explained by
`dbstat`/`page_size`: display pages 9,952 (10,190,848 bytes; payload
9,475,062, unused 613,658), chunks pages 5,237 (5,362,688; payload 5,100,455),
header pages 792 (811,008; payload 787,595), schema 12 pages (12,288). The
per-shard logical range is 128.0-145.0 B/row (text 32.9-41.0, exact 4.26-7.47,
display frames 74.9-84.1). Small freshly built files have noisy APFS
`st_blocks` (one median shard 139.26; a few inflated outliers); the full-shard
allocated density is the reliable allocation number.

Installed full v3 shards contradict no sample component:

| Full shard | Rows | File bytes | Logical B/row | Allocated B/row | Text frames B/row | Exact frames B/row |
|---|---:|---:|---:|---:|---:|---:|
| `__0` | 114,039,036 | 15,605,567,488 | 136.84 | 136.87 | 23.84 | 12.97 |
| `__1` | 114,046,852 | 15,642,244,096 | 137.16 | 137.24 | 23.85 | 12.97 |

Sampled display frames average 93.26 B/row (shard 0 95.91, shard 1 90.61;
raw factored display 276.49 B/row); sampled deep content gives residual
full-file overhead ~6.89 B/row. Full-shard exact chunks contain 196,606/196,636
frames (no split parts); text chunks 22,333/22,334 frames (max split part 6).
Dictionary cost is negligible (65,536 B per 114M-row shard).

## Duplication, identifiers, and normalized search fields

**Row/factor shape.** All 120,000 sample rows and all 8,160 deep full-shard
sampled rows match the positional factor shape (0 raw fallbacks). Raw Core JSON
is 911.34 B/row; factored row JSON is 246.39 B/row (73.0% saving). Stored value
strings account for 173.21 B/row; **73.17 B/row is JSON structural overhead**
(brackets, quotes, separators, field names). Unique rows 120,000, display
tuples 119,963 (37 repeats), search tuples 119,964, identifier tuples 120,000;
zero cross-shard duplicate rows or record IDs. Tuple deduplication is not a
lever.

**Strings.** Most bytes are near-unique text: title 118,633 unique strings /
120,000 rows (65.28 raw B/row, duplication 1.01), author 93,403 (21.78 B/row,
1.28), edition 81,567 (28.27 B/row, 1.47), publisher 59,615 (21.84 B/row,
2.01), year 426 (3.77 B/row, 281.7), content type 5 (11.66 B/row). Language
lists have 78 distinct values. Cross-shard exact-string overlap is modest:
publisher 7,980 strings shared across shards (166,919 bytes), author 5,265
(99,874), edition 5,787 (97,248), title 541 (11,530). Global unique FTS tokens
are 201,858 versus 412,049 summed per-shard uniques (2.04x shard-local
vocabulary repetition), but the token dictionary compresses small; full-value
dictionary encoding did not beat column zstd on title/author/edition/publisher
(see below).

**Identifiers and reversible factoring.** Sample identifier values are 2.329
per row raw; `aarecord_id == [record_id]` for 120,000/120,000 and the record-ID
scheme alias (`oclc:<n>`) matches `identifiers.oclc` for 120,000/120,000. After
those existing factor removals only 0.329 values/row remain (isbn10 18,995
values on 16,502 rows; isbn13 18,998 on 16,502; issn 1,497 on 1,472; doi 9;
isbn_invalid 1). Record IDs are all `oclc:` + 7/8 decimal digits (12/13 chars,
100% numeric suffix). ISBN-10/13 are 100% checksum-valid; ISSN 1,482/1,484
unique values are valid. Checksum-stripped digit packing needs about 29.9 bits
per ISBN-10, 39.9 per ISBN-13, 23.5 per ISSN and 25.2 per OCLC value (3.15
B/row for OCLC), versus literal 80/104/64.6/60.7 bits; on the prefix sample
that totals ~1.42 B/row for residual typed IDs + ~3.15 B/row for numeric OCLC,
while the measured columnar zstd cost is 1.89 B/row residual IDs + 2.79 B/row
record IDs, so typed packing offers only ~0.5-1 B/row over column compression
there. Row-order diversity is much higher in full shards: the deep
sample sees 24-25 identifier schemes (asin, doi, gbooks, gbooks_other, goodreads,
hathi, isbn10/13, issn, lccn, lgrsnf, librarything, link, md5, nexusstc,
ocaid, oclc, ol, openlib_source_record, pmid, rgb, zlib), 8-9 record-ID schemes
(including gbooks, nexusstc, hathi, isbndb/ol, rgb, cadal_ssno), alias coverage
falls to 93.2-94.8%, and residual identifier values rise to **1.17 per row**
(7.44 compressed B/row across 19 residual schemes). Search DOI/ISBN-13 claims
duplicate identifier claims: 19,007 duplicate claim pairs = 2.06 B/row raw
(247,159 bytes), all removed by `set(row.keys())` in the index builder.

**Search fields and normalized text.** Every non-empty `search_*` field equals
the corresponding `display.*_best` (title/content-type 120,000 equal; author
112,633 equal + 7,367 both empty; publisher 104,191 + 15,809 empty; edition
119,994 + 6 empty; year 113,127 + 6,873 empty). `search_doi == identifiers.doi`,
`search_isbn13 == identifiers.isbn13`,
`search_most_likely_language_code == display.most_likely_language_codes`, and
`display.language_codes == display.most_likely_language_codes` for all 120,000
rows (also no deep-sample mismatch). Search fields currently stored in factored
rows duplicate 2.64 raw B/row; reconstruction with exception bitmaps measured
0.0016 B/row in the columnar prototype; contract-preserving exceptions remain
required and were zero on all sampled rows. Preferred fallback uses the search
field when `_best` is empty (author 7,367; publisher 15,809; year 6,873 rows).
Normalized FTS tokens: 1,417,183 occurrences = 11.81/row (title 1,049,032,
author 368,151) from 87.05 raw title/author B/row; zero-order token entropy is
13.33 bits/token = 19.68 B/row (baseline only, not an achievable order-free
floor).

## Posting-list density and succinct floors

Measured sample (120,000 rows) and bounded full-shard frame samples:

| Metric | Text (`bits=2`) sample | Exact (`bits=3`) sample | Full text sample | Full exact sample |
|---|---:|---:|---:|---:|
| Unique keys / row | 3.434 | 1.329 | ~0.19 (per shard) | ~1.71 |
| Postings / row | 11.464 | 1.329 | est. 12.39 | est. 2.13 |
| Mean list length | 3.34 | 1.0002 | ~67 | ~1.1 |
| Singleton-key share | 71.2% | 99.99% | high | high |
| Max list length (sample) | 3,549 | 8 | ~369k | ~28 |
| Mask entropy bits/posting | 0.974 | 0.808 | 0.785/0.923 | 0.997/0.991 |
| Varint posting bytes/posting | 1.93 | 2.80 | - | - |
| Front-coded keys zstd B/row | 10.50 | 2.57 | ~0.98 est. | ~4.58 est. |
| Combinatorial bits/posting | 9.971 | 13.29 | 1.715/1.675 B | 3.342/3.341 B |
| Elias-Fano bits/posting | 11.904 | 16.00 | 1.906/1.866 B | 3.621/3.619 B |
| Optimal Rice bits/posting | 11.905 | 19.37 | 1.754/1.713 B | 4.146/4.136 B |
| Compact v3 actual B/row | 36.73 | 5.70 | 23.84 | 12.97 |

Sample key-length quantiles: text p50/p90/p99 = 7/12/22 bytes, exact =
13/20/20. Sample mask counts: text mask 1/2/3 = 1,007,554/326,673/41,478
(title/author/both); exact mask 4/7 = 39,500/120,000 (claim / aliased record-ID
collision). Sample measured front-coded-keys-zstd + combinatorial + mask floor
is 26.19 B/row text and 4.91 B/row exact. At full-shard scale the combinatorial
floor is **23.29 B/row text + 11.96 B/row exact = 35.25 B/row vs 36.81 actual**
(only ~1.6 B/row, 4%, potential); Rice is worse for exact (13.66) and nearly
equal for text (23.77). Current zstd over clustered gaps can beat uniform
subset EF/Rice estimates, and finite-frame gap-entropy estimates are truncated
by sample size; these are practical estimates, not strict lower bounds. The
posting lanes are already close to density, unlike display storage.

## Structural prototype and empirical floors

Display/identifier columnar prototype (typed tags, length-prefixed values,
per-column zstd 9; lzma preset 6 as a stronger-compressor proxy; search fields
reconstructed with exception bitmaps; `aarecord_id`/alias removed):

| Layout | Display fields | Record ID | Residual IDs | Search/other | Total zstd | Total lzma |
|---|---:|---:|---:|---:|---:|---:|
| 120k-row sample, one stream/column | 54.56 | 2.79 | 1.89 | 0.0016 | **59.24** | **51.31** |
| Deep 8,160-row sample, one stream/column | 67.32 | 4.63 | 7.44 | 0.0016 | **79.39** | **71.92** |

The first four numeric columns are zstd B/row. Lzma totals use lzma for
sample display/rid/residual IDs (48.07 + 1.63 + 1.61) and for deep
display/rid plus zstd residual IDs (60.77 + 3.70 + 7.44); search is included.

Dominant sample columns (zstd/lzma B/row): title 26.63/23.43, author 9.47/8.50,
edition 8.71/7.73, publisher 7.04/6.28, content-type 0.41/0.34, year 1.26/0.98.
Deep content: title 34.93/31.65, author 14.17/12.77, edition 8.24/7.37,
publisher 5.72/5.14. Whole-value dictionaries only moved adaptive sample
display fields from 54.56 to 51.77 B/row (title dict 25.98 vs zstd 26.63), so
shared string dictionaries are not a large lever beyond column compression;
natural-language text fields dominate (~48 B/row sample lzma, ~60.8 B/row deep
lzma). Blocking shard 0 display+rid streams raises compression cost sharply:
block 32/128/1024/4096/10000 rows = 119.48/99.04/81.80/74.57/69.12 B/row. Any
columnar format therefore needs large display blocks or shared per-column
dictionaries; tiny blocks erase the structural win. Storage/frame overhead is
not included in columnar stream bytes; using the v3 sample SQLite residual
8.62 B/row (full-shard estimate 6.89) gives +/-1.7 B/row uncertainty and
likely understates per-column frame overhead.

**Full-corpus projection** (1,368,490,969 rows; measured estimates, not
guarantees):

| Scenario | B/row | Projected GiB | Projected TiB |
|---|---:|---:|---:|
| Compact v3 actual (shards 0/1) | 137.00 | 174.61 | 0.171 |
| Long-stream columnar zstd + comb. posting floor + 8.62 overhead | 103.11 | 131.41 | 0.128 |
| Long-stream columnar lzma + comb. posting floor + 8.62 overhead | 95.18 | 121.30 | 0.119 |
| Deep block-scale columnar zstd + floor + 8.62 overhead | 123.26 | 157.10 | 0.153 |
| Deep block-scale columnar zstd + floor + 6.89 full overhead | 121.53 | 154.91 | 0.151 |
| Deep block-scale columnar lzma + floor + 8.62 overhead | 115.78 | 147.57 | 0.144 |

These are empirical floors from bounded samples: the optimistic long-stream
row concatenates 120k rows across all shards in one stream per column; the
deep block-scale row compresses only 8,160 sampled full-shard rows. Neither
models full-shard 114M-row column runs, large-block random-access latency, or
per-column SQLite overhead. Posting floors are the combinatorial estimate with
sampled key compression ratios and mask entropy; actual long-shard key counts
need full qualification.

## Historical target verdicts (not engineering gates)

- **<100 B/row: borderline, not qualified.** Best measured zstd prototype is
  103.11 B/row (optimistic long-stream); deep block-scale zstd is 123.26
  B/row. Only the long-stream lzma proxy reaches 95.18 B/row (-4.82 gap), and
  deep lzma is still 115.78 B/row. A plausible path exists only with
  columnar/large-block storage, lzma-class rather than production zstd9
  compression, exact search/ID reconstruction, and succinct postings, and it
  still misses 100 at block scale. It does not justify a production format
  change on this evidence.
- **<60 B/row: no measured path.** The succinct posting floor alone is 35.25
  B/row; display text fields alone are 48.07 B/row with lzma (60.77 deep), and
  record IDs/residual IDs/overhead add another ~15-20 B/row. Even zero-cost
  postings would not fit the measured display text plus metadata under 60.
- **<40 B/row: no measured path.** Postings alone (35.25 B/row) leave 4.75
  B/row for all display, identifier, and page overhead; measured display text
  lzma alone is 48.07 B/row. Contract-preserving exactness (all field
  variants, null/empty distinctions, exact claim/text postings, no aliasing)
  rules out the lossy shortcuts that could close this gap.

## Proposal and disk-bounded migration path

Recommend **no production ingestion/format change now**. Keep compact v3; its
remaining structural opportunity is display text (~48-61 B/row lzma proxy) and
full-shard identifier diversity (residual IDs ~7.4 B/row zstd), not posting
lists or incremental compression tuning. If a later format is prototyped
outside this lane, require a fresh qualification on the pinned 12x10k sample
plus deeper full-shard blocks against compact v3 with complete Core equality
and exact/text search parity before admission.

If a future format qualifies, migrate disk-bounded, one shard at a time:
1. Build a candidate segment from an existing verified compact v3 segment
   streaming read-only (no network/raw re-download), into a staging file with
   atomic publish and a new receipt; never overwrite in place.
2. Verify full row decode equivalence (including missing/null/empty/list
   order), all identifier claims and reconstructed FTS text postings, and the
   existing query/pagination probes against the old segment. Keep dual readers
   and the old segment until verification passes; retain it for rollback.
3. Account peak space as old segment + new segment per shard before starting
   (roughly 2x today's shard footprint, ~30 GiB for a 114M-row metadata shard
   if density stays ~137 B/row, less if the new format is genuinely smaller),
   plus reserve and scratch caps. Pause/abort on the live disk floor.
4. Retire the old segment only after atomic switch and successful re-read;
   convert shard 0/1 first, measure real density, query latency and fidelity,
   and do not schedule the remaining 34 shards until the measured full-shard
   result demonstrates meaningful end-to-end savings with acceptable
   random-access performance.

## Verification

Run on the lane worktree (no formatters):

```sh
PYTHONPATH=. /Users/josh/repos/swarmholler/.venv/bin/python -m unittest test_metadata_density.py -v
/Users/josh/repos/swarmholler/.venv/bin/ruff check benchmarks/measure_metadata_density.py test_metadata_density.py
/Users/josh/repos/swarmholler/.venv/bin/ty check benchmarks/measure_metadata_density.py test_metadata_density.py
```

The benchmark run above exited 0. Logical sample component bytes are
deterministic; allocated bytes on the small freshly built scratch files can
vary with APFS block allocation as noted above, so the committed receipt
records one run. No production files, installed shards, downloads, or campaign
status documents were modified.
