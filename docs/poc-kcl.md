# PoC: KCL embedding (fleetr#3)

Date: 2026-12-10. Code: `poc/kcl` (own `[workspace]`, not part of the fleetr build).
Environment: Linux x86_64 cloud VM, 4 cores, 15 GiB RAM, Rust stable 1.97.0.

## Setup
- KCL is **not published on crates.io** (`kcl-lang`, `kclvm-api`, `kclvm-runner` all 404). The official Rust SDK wrapper is the git crate `kcl-lang` from https://github.com/kcl-lang/lib (a ~3 GB repository), which itself only re-exports `kcl-api` from https://github.com/kcl-lang/kcl. fleetr therefore depends on `kcl-api` directly from https://github.com/kcl-lang/kcl at tag `v0.13.3` (fleetr-ctl#18, fleetr-schema#11, fleetr#19), avoiding the `kcl-lang/lib` fetch.
- PoC pins `kcl-lang` at rev `46021c51888b6089f8bc78821f03c3888b0b8edf` (SDK 0.13.4). GitHub git access works from this environment.
- Reproduce: `cd poc/kcl && cargo run --release` (KCL) and `cargo build --release --no-default-features` (baseline without KCL).

## Results

### Evaluation from Rust: works
`API::default().exec_program(&ExecProgramArgs { k_filename_list, k_code_list, .. })` evaluates in-memory source (no files needed) and returns YAML (`yaml_result`; `json_result` is also available). A Deployment schema with a `check:` block and one instance:

```
web:
  name: web
  replicas: 2
  containers:
  - name: app
    image: oci:/var/lib/fleetr/app
```

### Type error `replicas = "3"`: reported with file, line and column
```
error[E2G22]: TypeError
---> File bad_type.k:14:5: expected int, got str(3)
---> File bad_type.k:7:5: variable is defined here, its type is int, but got str(3)
```
Both the use site and the schema attribute declaration are located correctly.

A `check:` violation (`replicas = -1`) is also located:
```
EvaluationError
---> File bad_check.k:12:7: Instance check failed
---> File bad_check.k:10: Check failed on the condition: replicas must be >= 0
```
API quirk: the type error comes back as `Err(anyhow::Error)`, the check failure as `Ok(result)` with a non-empty `err_message`. A wrapper must treat both as failure.

### Binary size (release, x86_64)
| Build | Unstripped | Stripped |
|---|---|---|
| Baseline (same `main`, no KCL) | 449 KB | 345 KB |
| With KCL evaluator | 19.5 MB | 13.5 MB |
| **Delta** | **+19.1 MB** | **+13.2 MB** |

### Build time
Clean release build with KCL: 2m11s wall (7m50s CPU) on 4 cores, 424 crates compiled. Dependency fetch/resolve of the git repos took about 1m50s the first time.

### API stability
- Version 0.x (0.13.3 core / 0.13.4 SDK), git-only distribution, Rust edition 2024 (needs Rust >= 1.85; core declares `rust-version = 1.83`).
- The public surface is protobuf-generated structs (`ExecProgramArgs`, `ExecProgramResult`) re-exported from `kcl_api::gpyrpc`; the SDK internally goes through a C-ABI `unsafe` call path.
- Side effect: evaluation creates `~/.kcl/kpm` in the user's home directory.
- Hypothesis: field names of the protobuf structs may change between 0.x releases. Verify by bumping the pin to the next tag and rebuilding `poc/kcl`.

### LSP
Available: `kcl-language-server` lives in the KCL repo (`crates/tools/src/LSP`) (editor plugins are documented by KCL, not checked here). Not exercised in this PoC (hypothesis: completion works with the generated `fleetr.k`; verify in fleetr-schema#1 by opening a manifest in an editor with the LSP).

### Nickel (not built)
`nickel-lang-core` 0.19.0 is on crates.io (updated 2026-09-17) and `nickel-lang-lsp` exists. Not measured here because KCL met the criteria; it remains the fallback.

## Decision
**KCL.** It evaluates from Rust with in-memory sources, gives precise line/column type and `check` errors (the main reason we chose a typed language), and has an LSP. The costs are acceptable for a single `fleetr` binary: +13 MB stripped, about 2 minutes extra clean build, and a git-only 0.x dependency.

Mitigations, to apply in fleetr-ctl#2:
- Pin the `kcl-api` git dependency by tag (`v0.13.3`), never by branch; do not depend on the `kcl-lang` wrapper crate (it pulls the ~3 GB `kcl-lang/lib` repository).
- Keep KCL behind one function in `fleetr-ctl` (source in, JSON or located error out) that treats both `Err` and non-empty `err_message` as failure, so a later switch to Nickel touches one place.
- shortcut: KCL is linked unconditionally into `fleetr`; put it behind a cargo feature if build time or binary size becomes a problem for `server`/`agent`-only builds.

Revisit (switch to Nickel) if: the pinned KCL stops building on stable Rust, the API breaks on two consecutive bumps, or the binary delta exceeds 30 MB.
