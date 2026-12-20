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
| [libtorrent 2.0.11](https://pypi.org/project/libtorrent/2.0.11/#files) | CPython 3.12 wheels for both musl arches and macOS arm64; no cp315 or abi3 wheel. | Keep the declared 3.12 bundle runtime and qualify its local parser test on the appropriate targets. For today's whole-project cp315 type gate, separately qualify a compatible provider build; 3.12 wheel tests do not close this gate. |
| [isal 1.9.1](https://pypi.org/project/isal/1.9.1/#files) | Candidate cp315 wheels for both musl arches and macOS arm64. | Qualify and checksum-pin through the owned registry. Compare the actual accelerated reader against the stdlib fallback. |
| [orjson 3.13.0](https://pypi.org/project/orjson/3.13.0/#files) | Candidate cp315 wheels for both musl arches and macOS arm64 via universal2. | Qualify and checksum-pin through the owned registry. Compare the actual accelerated decoder against the stdlib fallback. |

Registry owner: use Stuff's [PyPI publication procedure](https://github.com/laputa-systems/stuff/blob/main/docs/PUBLISHING.md#publish-a-registry).
Restore or verify origin/replica coverage first; publish through the normal
writer with native import checks and checksum readback across the fleet
floor, not via direct consumer installation from public PyPI. Source builds
and artifacts must satisfy the fleet execution boundary. Consumer: update
the owned lock with those exact files and rerun both offline profiles in
[Development](development.md) on pinned CPython 3.15.1. Qualify the separate
3.12 bundle runtime in its own targeted test entrypoint. Require Ruff and ty at zero
findings, a real DuckDB import witness, a real local bundle parser witness
and both accelerator/fallback paths. An optional test that skips is not
provider qualification. If cp315 compatibility cannot be delivered without
changing the supported Python boundary, surface that choice to the owner;
do not weaken the gate or install a wheel for the wrong ABI.

### Concrete next steps for the two native providers

- **DuckDB:** Use the [owner-approved native Python-build wheel lane](https://github.com/laputa-systems/python-build/blob/a6a5324c4a33b52e18002f6f10aab830441fd1cf/docs/wheels.md), not consumer-side source installation. [The 2.0.1 sdist metadata](https://pypi.org/pypi/duckdb/2.0.1/json) gives 16,997,227 bytes and SHA-256 `5b3f493140e35b75298ee0fc606d98e3065e8601e64fe81b09326de7a6fd68e0`. Lock its source and CMake recipe; first admit scikit-build-core 1.2.1, nanobind 3.1.0 and transitive pathspec 1.1.1 through the approved build index. The pinned NumPy 2.5.5 x86-musl file was listed; scikit-build-core returned 404 and the other two lookups timed out. Preserve upstream's real `cp312-abi3` tag and verify the final bytes import on owned CPython 3.15.1 under native Alpine. Require a no-network ZSTD Parquet round-trip and a separate synthetic invocation of `map_torrents.py` asserting one unambiguous record plus rejection of a bad input hash before output publication. No wheel or native witness has passed yet; no approved isolated native wheel runner was available here.
- **Libtorrent:** Prefer qualifying the product's existing CPython 3.12 boundary to expanding to 3.15. The [upstream binding](https://github.com/arvidn/libtorrent/blob/v2.0.11/bindings/python/src/torrent_info.cpp) is compiled and owns the returned file view; keep the original native object alive. A private checked adapter preserved parser exceptions and rejected bad provider shapes in synthetic tests. Keep Ruff and ty over every first-party file; make the real parser fixture separately mandatory, with one test and zero skips. Bootstrap a fresh native CPython 3.12 environment from approved, hash-locked interpreter and libtorrent 2.0.11 artifacts with no network fallback; verify import of the native extension, actual bundle results, and matched import performance. The owned index returned 404, the current publisher admits only the 3.15 floor, and no approved 3.12 artifact ingress was found. A 3.15 source build requires additional pinned native inputs and does not itself supply typing metadata. Neither a real provider run nor the exact pinned ty run was observed for this private candidate; it was not promoted.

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
