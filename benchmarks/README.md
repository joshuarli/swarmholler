# Offline catalog measurements

This checkpoint exercises the **native JSONL/gzip shard**, not the upstream
Parquet starter catalog. No third-party metadata, archive or download was used.

## Reproduce

From a checkout, with Python 3.11+ and SQLite with FTS5:

    python3 -B -m unittest test_bench_native test_native_aa
    python3 -B bench_native.py --rows 10000 --source-revision "$(git rev-parse HEAD)" --output /tmp/swarm-10k.json
    python3 -B bench_native.py --rows 1000000 --source-revision "$(git rev-parse HEAD)" --output /tmp/swarm-1m.json

Use a fresh output file. The runner builds an isolated disposable catalog in
its workspace and runs exact identifiers, DOI aliases, multiple editions,
Unicode and prefix matching, title+author filters, broad queries, pagination
and empty/missing queries against the actual search implementation. Random-
looking binary identifiers avoid giving compressible sequential IDs to SQLite.
Text/key mixes are synthetic: they cannot establish the source corpus size,
licensing, query distributions or production compression ratios.

For a longer run select 10,000,000 rows and an adequately sized, explicitly
chosen --workspace and --budget-bytes. Do not infer a 10M qualification from
the 1M data below. The measured 1M sampled working set suggests about 3 GiB
before extra reserve for a similar 10M fixture; this executor had less than
that free on the real workspace filesystem. The benchmark checks the
requested free space up front and samples regular file allocation every
10 ms. That is a lower bound, not a filesystem quota. Benchmarks kept the
compressed fixture and did not write decompressed JSONL files.

## First measured receipts

Raw reports: [native-density-baseline.json](native-density-baseline.json).
The first two scale comparisons used Linux x86_64, Intel Xeon Platinum 8573C,
Python 3.12.16/SQLite 3.55.0, a tmpfs workspace, and the standard-library
parser and gzip reader; timings are one exploratory observation per arm.
Every timed region used the original native importer or the bounded candidate
through the same harness. CLI checks and unit tests are separate.

| Synthetic rows | Accepted | Installed baseline/candidate | Sampled peak baseline/candidate, including gzip | Ingest elapsed baseline/candidate |
| --- | ---: | ---: | ---: | ---: |
| 10,000 | 9,952 | 2,420,736 B / 2,420,736 B | 3,162,112 B / 3,162,112 B | 0.271 s / 0.280 s |
| 1,000,000 | 995,260 | 240,279,552 B / 240,279,552 B | 313,626,624 B / 313,626,624 B | 33.922 s / 37.211 s |

The 1M candidate used 295,608,320 B peak process RSS; ~241.4 installed
bytes/accepted row. At this scale the item table alone was 163.3 MB (~68%),
FTS around 27.8 MB (~12%), the unique identifier index 27.7 MB (~12%), and
DOI keys 21.5 MB (~9%). Warm search p95 was 0.73 ms baseline / 1.32 ms
candidate in these synthetic queries. First-pass timings do **not** mean
cold disk: OS caches were not flushed, and later requests reopen the usual
read-only SQLite connections. CPU, query and write bytes on tmpfs are not
a claim about physical I/O or production throughput. Preserve all records,
references and source fields; this tranche intentionally changes no schema.

The first four SQLite pilots used a separate Linux ext-family workspace,
identical 250k generated rows and a common bounded-import source. They are
one observation per arm, all goldens passed, and none changed the default:

| Arm | Installed | Sampled peak including gzip | Ingest |
| --- | ---: | ---: | ---: |
| 4 KiB pages | 60,092,416 B | 78,434,304 B | 7.203 s |
| 8 KiB pages | 59,375,616 B | 77,717,504 B | 7.406 s |
| 16 KiB pages | 59,113,472 B | 77,455,360 B | 7.270 s |
| 4 KiB with deferred FTS rebuild | 60,100,608 B | 78,442,496 B | 6.770 s |

Retain 4 KiB/ordinary FTS until replicated representative samples show an
end-to-end win. Larger pages saved at most ~1.6% here; deferred FTS rebuilt
slightly faster once but saved no space. The stronger next experiment is
compressing the display payload without losing searchable content or exact
identifiers; compare an optimized SQLite reference and full index/offset
overhead, not just compression of a JSON stream.

## What the local import does and does not enforce

    python3 native_aa.py import-shard --database /path/to/native_aa.db --sha256 EXACT_HASH \
      --max-db-bytes 8388608 --min-free-bytes 1048576 /path/to/aarecords__0.json.gz

These numbers are an example fixture budget, not a recommendation for a
production shard. Set the budget from measured input and free space.
The input stays put. The database-byte limit caps new SQLite file pages;
preflight reserves that amount plus the requested free minimum, and free
space is checked again before publication. This is **not** a hard cap for
all other processes, input staging, SQLite temporary files, unrelated
sidecars or storage allocation metadata; a competing writer can fill the
volume afterward. JSONL records over 16 MiB (or the chosen limit) are
rejected. Small JSON arrays are accepted under that same bound for the whole
array. No alternate unbounded decoder is used. A local compressed source
still has to be available in full before import. This change introduces
no download overlap controls, network transport changes or source deletion.

Publication links a checked, flushed temporary database without copying
or replacing an existing one, then flushes the directory. On retry, an
identical already published digest returns zero new records; different
bytes for the same named shard are refused. Late errors can leave a
published, readable shard; verify with status or retry the exact source.
An interrupted incomplete shard is rebuilt, not resumed mid-transaction.
A killed process can leave an unpublished temporary directory; no
automated cleanup removes user files. Kernel/filesystem power-loss
qualification and macOS/APFS timing remain open.

Qualification went through the real local import and search commands:
a one-page cap refused without publishing, an 8 MiB cap admitted 9,952
synthetic rows, a retry returned 0, and search found both target editions.
Forced before/after link errors, gzip truncation, digest mismatch and
oversize input are tested. The full offline suite passed on Python
3.13.5/SQLite 3.46.1 with optional integration skips. The same pre-existing
zlib3 ATTACH URI failure occurred on both original and candidate under the
other local SQLite 3.55.0; the native tests pass on that version too.

Next: measure authorized realistic input distributions, qualify 10M under
a real disk quota and native macOS, finish source/workspace accounting and
verified import/resume policy, and explore a properly size-accounted compact
read-only layout. The final bulk download is still not authorized.

## Zero-input-staging result

For an authorized gzip stream with an independently known compressed SHA-256
and a safe local SQLite budget, use:

    producer | python3 native_aa.py import-stream aarecords__0.json.gz \
      --database /path/to/native_aa.db --sha256 EXACT_HASH --max-db-bytes SAFE_INTEGER_LIMIT

Here producer is a caller-supplied input stream, not a built-in downloader.
The reader checks gzip CRC and consumes all compressed bytes (including
concatenated members and padding) to EOF before the verified SHA-256 and
SQLite/FTS checks can authorize publication. A wrong digest, corrupt
trailer, truncated stream, budget-triggered SQLite FULL or injected ENOSPC
at publication leaves no new catalog. No actual filesystem was filled.
If the expected digest already exists, the command returns 0 without
reading stdin; check status before restarting an external producer if its
early pipe exit matters. Mid-shard interruption still requires replaying
that shard, not restarting the entire catalog. This is stdin only, not
streaming or modifying any remote retrieval pathway.

The real CLI admitted the same 995,260 records from the one-million-row
generated gzip and hit all query goldens, without a compressed input file
on disk. Installed SQLite size was **240,279,552 B**, sampled peak
**240,283,648 B**, versus a **73,342,976 B** compressed fixture allocation
for the staged test. The pipeline's observed 51.21 s includes generation
and compression on the synthetic producer side, unlike the standalone
ingest timings above. These byte counts are a fixture result, not a
full-corpus savings promise or a matching-fs timing comparison. Evidence:
[stream and display-spike receipts](stream-and-display.json).

Reproduce stream qualification on that exact synthetic reference:

    python3 -B bench_stream.py --reference /tmp/swarm-1m.json \
      --source-revision "$(git rev-parse HEAD)" --workspace /path/to/test-filesystem \
      --output /tmp/swarm-stream-1m.json

The reference must come from the same generator and compatible Python/zlib
compression implementation; any differing compressed bytes are refused.

## Display-block spike, not a backend

On 248,815 accepted synthetic rows, zlib block compression of the item
display fields plus a 12-byte per-block offset table used 10.26–14.75 MB
versus 40.80 MB of SQLite item-table pages. Retaining the existing index
and identifier allocations in the estimate gives **29.56–34.05 MB** versus
60.09 MB installed, or **43–51%** lower by component accounting. A
**64-row** block was the starting candidate for the follow-up below: 32.31 MB illustrative
total and 0.30 ms sampled p95 random display decode. Each variant compared
512 actual reconstructed display rows to SQLite; these isolated reads
were about 9–33x slower than the SQLite comparator, and timings were not
isolated from other host workload. No full backend, query/ranking parity,
file validation policy, corruption handling or combined top-k latency is
proven. No schema changes or production adoption. Test grouped top-k
decodes and a byte-addressable row payload against representative data
before treating the estimate as a built search index.

    PYTHONPATH=. python3 -B benchmarks/display-block-spike.py \
      --workspace /path/to/test-filesystem --output /tmp/swarm-display.json

## End-to-end compressed-display follow-up, still experimental

This follow-up builds actual compact files: a SQLite index with ID/DOI
lookups and contentless FTS, plus compressed display and offset files.
It does not just subtract the old item table. After querying the compact
index, it decodes and assembles the same result shape using the existing
hit mapper. It checks complete ordered hit lists against public
native_aa.search for 21 cases including exact IDs/DOI, Unicode and
diacritics, duplicate editions, many matches, empty/miss, and offsets
20 and 200. Offsets skip display decoding only after selecting the same
ordered candidate IDs; an avoided late display decode is part of the
prototype cost model. A per-request cache reuses decoded blocks; there is no
between-query cache in the prototype. Lazy JSONL decodes only the selected
row's JSON, not the full decoded block. Warm timings include opening the
catalog, SQL selection, display reads and assembling hits. They make no
claim for cold storage, process startup, UI, network or multi-shard search.

The 250k-row fixture (248,815 accepted) yields 525 exact comparisons per arm
in each of two independently built runs, with equal ordered-result
fingerprints across all variants. Warm measurements alternate SQLite-first
and prototype-first; the second run reverses prototype construction order.
Allocated bytes include the compact SQLite database, display blocks and
offset table on an ext-family filesystem. The comparison leaves production
storage and search unchanged.

| Layout | Installed | Top-20 positive warm p95: SQLite / compact, ms (forward; reverse) | Mixed warm p95: SQLite / compact, ms (forward; reverse) |
| --- | ---: | ---: | ---: |
| 64 rows array | 38,453,248 B (-36.0%) | 1.67 / 4.17; 1.77 / 3.90 | 1.42 / 3.37; 1.57 / 3.38 |
| 64 rows jsonl | 38,449,152 B (-36.0%) | 1.80 / 2.32; 1.68 / 2.22 | 1.59 / 2.07; 1.42 / 1.99 |
| 32 rows jsonl | 40,185,856 B (-33.1%) | 1.75 / 1.89; 1.88 / 2.03 | 1.49 / 1.88; 1.44 / 1.79 |

**Steering:** keep the 32-row lazy prototype for a richer-input gate.
At 161.5 B/accepted row it is well above the retired 100 B goal, but the measured
33.1% storage reduction is real for this fixture, with broad/top-20
warm p95 about 8% slower and mixed p95 about 25% slower in both runs. The narrower 64-row
lazy files make the common top-k case slower, while the eager 64-row
array's larger decode regression is not worth a production experiment.
Neither small-host timing nor synthetic vocabulary justifies replacing
SQLite yet; first test 32-row layouts on representative authorized
metadata, larger dictionaries and multiple shards, native macOS/APFS,
and cold-enough storage. A portable format, corruption checks and memory
accounting still need to be designed if that gate passes.

    PYTHONPATH=. python3 -B benchmarks/display-query-spike.py \
      --workspace /path/to/test-filesystem --output /tmp/swarm-query-forward.json
    PYTHONPATH=. python3 -B benchmarks/display-query-spike.py \
      --workspace /path/to/test-filesystem --output /tmp/swarm-query-reverse.json --reverse

[Raw ordered-parity and latency receipts](display-query-end-to-end.json).

## Direct compact construction, no intermediate metadata database

The 32-row lazy design can now consume the verified synthetic gzip pipe
and build compact SQLite ID/DOI/FTS structures plus display blocks in one
pass. The staged comparator reads the same gzip into the current native
SQLite catalog first, then generates the compact shadow files. Neither
arm stores the compressed input. Each compact result was compared against
the public SQLite search for all 21 ordered-hit cases; all 2,100 direct
and staged hit comparisons across two build orders matched the same
fingerprint. The fixture has 250,000 input and 248,815 accepted rows.

| Layout | Sampled peak allocated | Installed | Wall time, staged-first / direct-first |
| --- | ---: | ---: | ---: |
| Staged compact | 100,278,272 B | 40,185,856 B | 17.67 / 16.61 s |
| Direct compact | 40,038,400 B | 40,038,400 B | 13.81 / 16.27 s |

The direct form avoided **60,239,872 B (60.1%)** of sampled peak
allocation and installed at 160.9 B/accepted row, still above the retired
100 B research goal. Across these two warm runs, direct top-20 p95 was
1.69 / 1.96 ms vs SQLite 1.70 / 2.04 ms (no defensible speedup claim);
mixed p95 was 1.65 / 1.87 ms vs 1.48 / 1.82 ms. Elapsed time includes the
same synthetic producer in both arms. Sampling every 10 ms captures
regular-file allocation under the private arm directories, not total
filesystem use, RSS, or necessarily transient peaks shorter than a sample.

The prototype refused wrong digest, corrupt and truncated gzip, SQLite
page and display byte caps, and an existing output. It accepted a
concatenated stream including trailing padding only with the exact digest
and preserved duplicate-ID behavior. A separate Linux test really
exhausted a new 8 MiB tmpfs, observed ENOSPC, and verified no published or
staged files remained. The experiment's isolated rename is not a
concurrent-writer or power-loss guarantee. Regular product imports and
search are unchanged.

From the repository root, with the same Python/zlib fixture generator and
a scratch path with at least 384 MiB free:

    python3 -c 'import json; print(json.dumps({"fixture": json.load(open("benchmarks/display-query-end-to-end.json"))["forward"]["fixture"]}))' > /tmp/swarm-direct-ref.json
    PYTHONPATH=. python3 -B benchmarks/display-query-spike.py \
      --workspace /path/to/test-filesystem --output /tmp/swarm-direct-forward.json \
      --direct-reference /tmp/swarm-direct-ref.json
    PYTHONPATH=. python3 -B benchmarks/display-query-spike.py \
      --workspace /path/to/test-filesystem --output /tmp/swarm-direct-reverse.json \
      --direct-reference /tmp/swarm-direct-ref.json --reverse

Actual filesystem-full witness, on Linux with bubblewrap and a fresh,
strictly size-limited tmpfs (not the host's scratch or root filesystem):

    bwrap --ro-bind / / --size 8388608 --tmpfs /tmp --proc /proc --dev /dev \
      --chdir "$PWD" -- env PYTHONPATH=.:benchmarks PYTHONDONTWRITEBYTECODE=1 \
      python3 -B benchmarks/direct-compact-full-witness.py

[Raw build/order, parity and latency receipts](direct-compact-250k.json).
Those timings identify the original measured implementation in commit
`2f760a392d1ab4fd3d2c80db29e943c0db82b289`. After strict Python cleanup,
a separate 250k run retained the exact ordered-result fingerprint and
allocated bytes. The locked fleet CPython 3.15.1 / SQLite 3.53.1 also
qualified the complete experimental path on a [separate 10k smoke
fixture](direct-compact-owned-python-10k.json): 9,952 accepted, 1,050
ordered-hit comparisons across both arms, and all six admission/refusal
checks plus concatenated gzip succeeded. That is a runtime compatibility
smoke, not a replacement for the larger timing measurement.
Next gate: a traceable, representative licensed metadata sample,
real dictionary/DOI/posting component measurements and multi-shard
validation. No bulk input or product promotion.

## Direct DOI stems: worthwhile accounting, not a format promotion

The optional `--prefix-doi` arm factors a normalized DOI at its first slash.
It stores a stem once, followed by exact suffix and item tuples in a
WITHOUT ROWID table; the only query change is using two bound parts for
the DOI arm. This remains inside the one-pass experimental writer:
no input or full metadata database is staged in either direct arm.

Under locked Linux x86-64 musl CPython 3.15.1 / SQLite 3.53.1,
two separate 250k synthetic runs accepted 248,815 identical rows
and kept 167,699 DOI links across
26 distinct stems. Both compact
arms and their staged comparators matched all 2,100 complete ordered
public SQLite hit comparisons (including aliases and shared DOI pages).
Digest, corrupt/truncated gzip and capacity refusals, existing-output
protection, and concatenated gzip admission were checked in both runs.

| Direct layout | Installed | DOI B-trees incl. stem dictionary | Build wall | DOI-only p95 / shared DOI p95 | Positive top-20 p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Flat | 40,038,400 B | 5,390,336 B | 21.02 s | 1.39 / 3.77 ms | 3.27 ms |
| Factored stem | 38,924,288 B | 4,276,224 B | 22.00 s | 2.88 / 4.40 ms | 3.61 ms |

Prefix factoring saved **1,114,112 B (2.78%)** of installed files;
the candidate is still **156.4 B/accepted row** against the retired 100 B
target. The display files were unchanged. Timings are individual warm
observations on a shared host, with flat staged-first and prefix
direct-first build order, not promotion-grade latency evidence. This
synthetic fixture's small stem dictionary also makes the storage result
unsuitable to extrapolate to the corpus. Keep both experimental; get a
traceable licensed sample and measure the roughly 12.9 MB primary
identifier data/index, 7.0 MB contentless FTS and 14.7 MB display files
before committing to a different production format.

Re-use the matched fixture and direct commands above. Add
`--prefix-doi --reverse` to the second invocation. Keep output paths
separate and compare the ordered parity digest and `doi_links` before
comparing size. See the [component and per-query raw
receipts](direct-compact-doi-prefix-250k.json).
