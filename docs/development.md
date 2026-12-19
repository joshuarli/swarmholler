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
- **Scope of the strict gates:** Ruff and ty pass for the changed compact
  benchmark and offline-runner files. The whole-repository dev profile is
  **not yet green**: 442 Ruff findings, predominantly missing annotations,
  and 45 ty diagnostics, including unresolved legacy optional dependencies
  and untyped process/SQLite boundaries. There is no blanket allowlist,
  ignored diagnostic, skip, or alternate weakened checker for this debt.
  Qualify optional providers and fix source boundaries instead.
- The unchanged starter workflow still uses DuckDB 2.0.1 separately.
  The owned package endpoint returned HTTP 503 during optional-wheel
  admission; the starter, libtorrent and optional accelerated importer
  environments are not certified by the development lock. No fallback to
  another registry or upstream runtime was used.
- Linux arm64/macOS arm64 native runs, fleet catalog registration, and
  hosted CI are separate onboarding gates. The core runs above are not a
  claim of fleet-wide qualification.

Use [the benchmarks](../benchmarks/README.md) for synthetic performance
and low-space exercises. Keep synthetic and properly licensed fixtures
separate from any eventual bulk metadata acquisition.
