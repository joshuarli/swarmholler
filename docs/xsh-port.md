# Swarmholler XSH port: intake and acceptance

Status: queued behind the strict Python baseline. This is a planning record,
not an implementation or an authorization to download a corpus. The current
reference for the inventory and provider diagnosis is
`1b092d1e3ebcfa7b46866ab5fbe20f03ac7a8509`. Pin the final green Python
commit and actual tool/provider artifacts before porting. Preserve that
checkout as the independent oracle until every retained surface passes.

## Unblock the reference first

On 2026-12-19 all four provider pages on the owned simple index again
returned HTTP 503. The published upstream file listings distinguish a
registry availability problem from target/ABI gaps. No public wheel was
installed, built, or imported for this diagnosis.

| Provider | Upstream evidence | Required next action |
| --- | --- | --- |
| [DuckDB 2.0.1](https://pypi.org/project/duckdb/2.0.1/#files) | Source archive and macOS arm64 abi3 wheel; no musllinux wheel on either architecture. | Qualify the pinned upstream source on both musl arches; submit target-native wheels with pinned provenance, or qualify the standard confined sdist build. Keep 2.0.1 and exercise actual local Parquet imports. |
| [isal 1.9.1](https://pypi.org/project/isal/1.9.1/#files) | Candidate cp315 wheels for both musl arches and macOS arm64. | Qualify and checksum-pin through the owned registry. Compare the actual accelerated reader against the stdlib fallback. |
| [orjson 3.13.0](https://pypi.org/project/orjson/3.13.0/#files) | Candidate cp315 wheels for both musl arches and macOS arm64 via universal2. | Qualify and checksum-pin through the owned registry. Compare the actual accelerated decoder against the stdlib fallback. |

Registry owner: use Stuff's [PyPI publication procedure](https://github.com/laputa-systems/stuff/blob/main/docs/PUBLISHING.md#publish-a-registry).
Restore or verify origin/replica coverage first; publish through the normal
writer with native import checks and checksum readback across the fleet
floor, not via direct consumer installation from public PyPI. Source builds
and artifacts must satisfy the fleet execution boundary. Consumer: update
the owned lock with those exact files and rerun both offline profiles in
[Development](development.md) on pinned CPython 3.15.1. Require Ruff and ty
at zero findings, a real DuckDB import witness, a real local `bt` bundle
parser witness and both accelerator/fallback paths. An optional test that
skips is not provider qualification. Do not weaken the gate or install a
wheel for the wrong ABI.

### DuckDB native wheel

Use the [owner-approved native Python-build wheel lane](https://github.com/laputa-systems/python-build/blob/a6a5324c4a33b52e18002f6f10aab830441fd1cf/docs/wheels.md), not consumer-side source installation. [The 2.0.1 sdist metadata](https://pypi.org/pypi/duckdb/2.0.1/json) gives 16,997,227 bytes and SHA-256 `5b3f493140e35b75298ee0fc606d98e3065e8601e64fe81b09326de7a6fd68e0`. Lock its source and CMake recipe; first admit scikit-build-core 1.2.1, nanobind 3.1.0 and transitive pathspec 1.1.1 through the approved build index. The pinned NumPy 2.5.5 x86-musl file was listed; scikit-build-core returned 404 and the other two lookups timed out. Preserve upstream's real `cp312-abi3` tag and verify the final bytes import on owned CPython 3.15.1 under native Alpine. Require a no-network ZSTD Parquet round-trip and a separate synthetic invocation of `map_torrents.py` asserting one unambiguous record plus rejection of a bad input hash before output publication. No wheel or native witness has passed yet; no approved isolated native wheel runner was available here.

### Bundle importer: dogfood `bt`

Replace libtorrent and its separate Python 3.12 environment, not the
existing retrieval implementation. The current Python importer and its old
parser are a migration oracle only; do not provision a new 3.12 environment
or qualify libtorrent as a permanent provider. Keep the old product behavior
until the new path passes its gates.

At [bt `69707d71691a`](https://github.com/joshuarli/bt/tree/69707d71691a6a55da02236e71bfa0daa4d9abf3),
the [documented CLI contract](https://github.com/joshuarli/bt/blob/69707d71691a6a55da02236e71bfa0daa4d9abf3/README.md#download-a-torrent)
would start a transfer for a local torrent path. Never use that as a parser.
There are no published releases or downloadable Actions artifacts at this
revision. The [offline Rust seam](https://github.com/joshuarli/bt/blob/69707d71691a6a55da02236e71bfa0daa4d9abf3/src/metainfo.rs#L77-L91)
can parse local bytes, but is not a drop-in importer:

- Swarmholler admits members up to 128 MiB; bt's normal metainfo entrypoint
  has a [4 MiB limit](https://github.com/joshuarli/bt/blob/69707d71691a6a55da02236e71bfa0daa4d9abf3/src/limits.rs#L1-L9).
  Keep both current bounds intact. Prove the bundle domain or make an
  explicit, bounded offline catalog policy rather than loosening download
  limits or silently dropping previously admitted members.
- bt [projects out hybrid padding entries](https://github.com/joshuarli/bt/blob/69707d71691a6a55da02236e71bfa0daa4d9abf3/src/metainfo.rs#L141-L157)
  and applies filesystem output-name and collision rules. The legacy parser
  [prefers UTF-8 name aliases](https://github.com/arvidn/libtorrent/blob/v2.0.11/src/torrent_info.cpp#L477-L522)
  and [renames collisions](https://github.com/arvidn/libtorrent/blob/v2.0.11/src/torrent_info.cpp#L845-L894);
  bt reads the base names and rejects conflicting outputs. This can change
  matching even for benign filenames. Preserve one-based selector indices,
  names and sizes on benign fixtures, including across padding or aliases.
  Never weaken output-path checks; deliberately rejected cases need an
  explicit compatibility decision, not a silent drop. Preserve raw metainfo
  v1 identity for v1 and hybrid, and make missing v1 explicit for v2-only records.
- bt is GPL-3.0-or-later; this checkout has no explicit license file. Keep the
  integration at an independently versioned executable boundary. Do not copy,
  link or redistribute donor code inside Swarmholler without reviewing
  license obligations.

Next, qualify a bt-owned metainfo-only batch command over a bounded framed
stdin/stdout contract: one persistent worker per import, ordered results,
explicit invalid inputs versus worker failure, no transfer, resolver or
session startup. The [pure decoder](https://github.com/joshuarli/bt/blob/69707d71691a6a55da02236e71bfa0daa4d9abf3/src/bencode.rs#L281-L312)
retains the raw info span and ordered file list; it is not a complete
metainfo acceptance check on its own. Reuse bt's parsing rather than create
another parser.
Private offline witness at the pinned donor: its exact decoder source passed
27 tests, including original ordinals `[1, 3]` across a padding entry, exact
raw info bounds, and a benign outer envelope over 4 MiB. A separate bounded
frame prototype passed three tests (multiple records in one stream, cap
before payload read, and truncated header/body). These witnesses used pinned
Rust on Linux x86-64, not the metainfo validator, a shipped helper, a native
musl artifact, or importer fidelity/performance.

Publish and checksum-lock the executable through the existing owned release
and Buildlib paths before provisioning it; `bt`'s current release workflow
targets Linux x86-64 musl and macOS arm64, so do not claim Linux arm64 coverage
before qualifying that artifact. No arbitrary PATH binary or per-member subprocess.

Run the real bundle entry point with the locked helper in an actual no-network
boundary on synthetic fixtures: accepted/outside/invalid counts, byte-identical
cache, repeated import, corrupt cache, archive size and checksum failures,
one-based ordinal and length parity, mixed v1/v2/hybrid, and worker failure
without new index writes after that failure. Compare elapsed time and peak
RSS with matched baseline runs before removing the old import and setup
instructions. Neither the bt helper nor these parity runs exist yet.

### SQLite compatibility preflight (offline, not a port)

Using checksum-pinned Linux x86-64 musl artifacts, the Python reference
from `bootstrap/python.lock` reports SQLite 3.53.1
(`c88b22011a54b4f6fbd149e9f8e4de77658ce58143a1af0e3785e4e6475127e9`);
XSH [a67be572](https://github.com/laputa-systems/xsh/releases/tag/release-a67be572c14014e7676edd821df92affbf0f76d8)
reports SQLite 3.54.1
(`555e07ef33f69a0957d24d8e555b702464a131d6f1607f4c3c1e4551e8e6ca76`).
Both have FTS5; XSH additionally reports STAT4 and USE_URI. Finish
qualification on the actual shipping engine rather than inferring from
dependency versions.

Using exact `native_aa.py` schema and unchanged `SELECT *` SQL shapes,
both engines opened the same physical shards read-only. All 18 small and
22 expanded synthetic query vectors matched byte-for-byte after explicit
type tagging, preserving row order. Covered BLOB IDs, case-insensitive DOI,
accented and CJK text, field prefixes, filtered DOI, and nonempty offsets
20 and 200. Two cross-shard pages matched actual Python `native_aa.search`;
the larger was a five-hit page spanning both shards. An XSH read-only
primary connection could attach an immutable read-only mapping via bound
file URI; the attempted write failed, with both database hashes unchanged.

The current native SQL has no ORDER BY; these fixtures do not guarantee
ordering across engines, real data or planner statistics. Keep stricter
pagination cases in the port acceptance suite. No throughput, APFS,
large-corpus or full-importer parity claim; strict provider checks still
gate the port.

## What has to migrate

There are 50 tracked Python files and the extensionless Python launcher at
the reference revision. The 18 `test_*.py` files are counted separately from
the 26 product modules and six developer scripts. Preserve the documented
commands or supply compatible entrypoint shims and prove them. Keep legacy
Python tests as an external oracle during migration, then port equivalent
coverage to native XSH tests before removing first-party Python from the
default tree. This does not require rewriting non-Python dependencies.

| Unit | Python surfaces and first proof |
| --- | --- |
| User-facing search | `swarmholler`, `federation.py`, `catalog_query.py`, `catalog_types.py`, `inventory.py`; keep CLI help, JSON and human output, exact ID/author/title matches, ranking, paging, coverage and loopback UI/API. `Swarmholler.command` and `index.html` are callers, not Python; exercise them against the new CLI/server. |
| Native ingest and sync | `native_aa.py`, `aa_sync.py`; prove same local-file and forward-only-gzip imports, independent shards, caps, checksum and publish/retry behavior without running the actual sync. |
| Source importers | `build.py`, `fetch.py`, `map_torrents.py`, `arxiv_index.py`, `zlib3.py`, `libgen.py`, `aa_dois.py`, `scimag.py`, `papers.py`; keep schema, source identity and optional provider behavior. Use local licensed or synthetic SQLite, Parquet and compressed fixtures. |
| Metadata and retrieval adapters | `archive_map.py`, `manifests.py`, `gather_manifests.py`, `mirror_manifests.py`, `import_bundle.py`, `releases.py`, `retrieval.py`, `scimag_fetch.py`, `scry_lookup.py`, `open_papers.py`, `actions.py`; freeze existing behavior with owned fixtures and fake endpoints, not a transport redesign or live requests. |
| Developer and research tools | `dev/offline_tests.py`, `bench_native.py`, `bench_stream.py`, `benchmarks/display-block-spike.py`, `benchmarks/display-query-spike.py`, `benchmarks/direct-compact-full-witness.py`; preserve public benchmark recipes, report schema, deterministic generation and fault witnesses. Compact formats remain research only. |

After the gate, freeze one fixture catalog, invoke the actual public CLI and
record normalized output and error transcripts. Establish the Buildlib-pinned
XSH/SQLite boundary once. Port read-only search and inventory first on the
existing database format, without waiting for new writers. Then run native
ingest, optional/source adapters and developer tooling as disjoint lanes
behind the frozen schema, CLI and fixture contracts. Keep the Python
reference and new artifacts in distinct directories. If a measured blocker
is in XSH or a dependency (for example FTS5 access, bounded compressed
streaming or local Parquet support), record the exact missing primitive and
prove it in a small disposable fixture rather than substituting a slower
tool or silently narrowing behavior.

## Acceptance: same answers, no regression

- Compare ordered records and every exposed field for exact identifiers,
  empty and Unicode/multilingual queries, filters, broad results, page
  offsets, duplicates and source-link collisions. Compare JSON and human
  output, exit status, stdout/stderr, and the loopback HTTP responses. Only
  normalize inherently variable values such as temporary paths or dynamic
  ports. Keep genuinely distinct editions and missing-value semantics.
- Open existing catalogs read-only with the new reader and open new catalogs
  with the reference. Check schema, logical rows, index integrity and digests
  bound to the original input. Keep same-platform byte determinism where the
  reference promises it; do not require byte-identical SQLite page layouts
  across different SQLite builds. Verify reinstall, rerun and rollback.
- Port existing native ingest success/failure witnesses: zero compressed
  staging for stdin, all gzip members and trailers, wrong digest, malformed
  and truncated input, oversized records, admission failure before consuming
  stdin, SQLite FULL, actual disposable quota/ENOSPC, interrupted publication
  and idempotent retries. A failed attempt must not publish partial results
  or damage existing catalogs. Test optional integrations with no external
  network, credentials, or corpus download; classify every skip by capability.
- In matched, interleaved Python/XSH runs on the same host, filesystem,
  SQLite version/compile options, fixtures and cache conditions, measure
  ingest elapsed/user/sys and rows/sec, warm and cold search p50/p95/p99,
  RSS, peak allocated working bytes and installed bytes. Use 10k for fast
  regressions, 1M for routine evidence, 10M and a pinned lawfully usable
  representative sample before promotion. Include staged/streamed import,
  exact and broad queries, deep pages and multi-shard search. Repeat paired
  orders; report variation and all failures. A first query is not cold disk
  unless cache state is demonstrated. Use macOS arm64/APFS for promotion
  evidence as well as Linux musl; do not pool platform results.
- No promotion on unexplained degradation. Preserve baseline fidelity first
  and require no material performance/storage regression in matched results;
  publish raw pairs and uncertainty. No tolerance is silently assumed when
  a result is noisy or slower. Run the mode the user will actually run,
  including startup and serialization, not just inner microbenchmarks.
  Existing density targets and the final human bulk-download gate stay
  separate and unchanged.
