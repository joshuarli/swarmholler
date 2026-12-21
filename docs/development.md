# Developing Swarmholler

The development checks use the fleet's approved Python profile. This is
not a new packaging contract: the existing standalone application and
optional starter/retrieval helpers are unchanged. Do not run a catalog
download to prepare development or exercise these checks.

## Provision the locked environment

Use an Alpine/musl host, a fleet-pinned musl image, or macOS 27+ arm64.
The vendored Buildlib launcher selects and verifies the exact CPython
3.15.1 archive and Buildlib 0.15.0 wheel using
[`bootstrap/python.lock`](../bootstrap/python.lock). It requires the
platform loader, POSIX sh, curl, trusted CA roots, tar with xz, and
sha256sum. Use the fleet-managed environment rather than modifying the host
distribution. Initial cache preparation needs access to the locked tool
artifacts, not access to any corpus.

Start with the fleet's `uv 0.13.8` already provisioned on PATH. The project
locks its own uv, Ruff 0.17.5, ty 0.0.104 and Buildlib from the fleet package
index. Bootstrap with the locked interpreter and disallow uv's automatic
Python downloads:

```sh
test "$(uv --version | cut -d' ' -f2)" = 0.13.8
python="$(sh bootstrap/buildlib-run -- -c 'import sys; print(sys.executable)')"
uv sync --locked --python "$python" --no-python-downloads
.venv/bin/uv lock --check --offline --no-python-downloads
```

From the repository root, after warming the caches:

```sh
UV_OFFLINE=1 sh bootstrap/buildlib-run -- -m buildlib check test --json
UV_OFFLINE=1 sh bootstrap/buildlib-run -- -m buildlib check dev --json
```

The `test` profile runs the complete existing unittest discovery. Its
in-process audit hook blocks external Python socket access and DNS while
allowing loopback fixtures; it is not a sandbox for subprocesses. The
`dev` profile requires the same suite **and** whole-repository Ruff and ty,
including the extensionless `swarmholler` entry point. Buildlib selects
`.venv/bin/uv` explicitly; it does not silently use another PATH version,
resolve dependencies or install tools while running checks.

## Qualification and remaining debt

- **Native Linux x86-64 musl:** CPython 3.15.1 / SQLite 3.53.1 and
  Buildlib 0.15.0 were restored from verified lock entries. The offline
  Buildlib test profile passed: 64 discovered, 48 passed, 16 optional
  skips. An older Python 3.13.5 / SQLite 3.46.1 check passed the same suite.
- **Whole-repository Ruff passes** with the exact pin. All 442 inherited
  lint findings and all first-party type diagnostics were cleared without
  changing checker rules or adding excludes or ignores. The strict pinned
  Buildlib `dev` profile still fails its type check on exactly seven
  unresolved optional imports; it passes offline and lint. A 10k synthetic
  staged/streamed test reconciled record counts and digest with zero
  compressed staging in the streamed arm. Matched flat/factored display
  smoke checks reproduced the ordered-hit fingerprint on the owned runtime.
- Linux arm64/macOS arm64 native runs, hosted CI and fleet catalog
  registration remain separate, unverified onboarding gates.

## Optional provider blocker

On 2026-12-19 four explicit HTTPS requests to the approved fleet package
index each returned **HTTP 503** with this response, with no credentials
or alternate registry used: `origin unavailable and the replica does not
hold this object`. Those responses did not supply release metadata or
compatible artifacts; they don't prove that matching public releases
are unavailable. The four lock-approved core dev packages restored normally.

| Optional package | Existing project pin | Owned simple index | Current runtime impact |
| --- | --- | --- | --- |
| DuckDB | `2.0.1` | [duckdb](https://pypi.17166969.xyz/current/simple/duckdb/) | Needed for the starter/Parquet builders, arXiv import, release mapping, and Z-Library 3 import; four ty diagnostics. Existing SQLite catalog search is independent. |
| isal | No version pin in the existing guide | [isal](https://pypi.17166969.xyz/current/simple/isal/) | Optional accelerated gzip reader; one ty diagnostic. The admitted stdlib gzip fallback remains tested. |
| orjson | No version pin in the existing guide | [orjson](https://pypi.17166969.xyz/current/simple/orjson/) | Optional accelerated JSON decoding; one ty diagnostic. The stdlib JSON fallback remains tested. |

These packages are not silently supplied by the existing development lock.
Before closing the strict profile, make the actual compatible provider
artifacts available through the approved index, pin and checksum them
through an owned lock, and rerun both type and relevant native provider tests.
Do not replace the imports with skips, stubs, lax types, or unapproved wheels.

One of the seven current diagnostics still comes from the legacy bundle
parser. Resolve it by replacing libtorrent with the [planned offline `bt`
helper](xsh-port.md#bundle-importer-dogfood-bt), not by adding a CPython 3.12
profile. The current product still uses the old parser until the helper has
parity and an owned pin. Do not install libtorrent for the new baseline.

Use [the benchmarks](../benchmarks/README.md) for synthetic performance
and low-space exercises. Keep synthetic and properly licensed fixtures
separate from any eventual bulk metadata acquisition.

The [XSH port intake](xsh-port.md) records the upstream wheel/ABI gaps,
Python surface inventory and matched promotion gates for the follow-up.
