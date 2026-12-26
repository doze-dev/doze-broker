# ci-plan: what CI runs for a change

A pull request does not run every job. The `plan` job in `.github/workflows/ci.yml` reads what the change touches and
runs the jobs that change can reach; its summary shows every job and why it runs or not. The merge queue, the nightly
run and a run started by hand run everything, and so does a pull request with the label `ci-all`.

```sh
bun tools/ci-plan/plan.ts                     # what CI will run for this branch (against origin/main)
bun tools/ci-plan/plan.ts --base A --head B   # between two commits
bun tools/ci-plan/plan.ts --mac-checks        # what `cargo xtask mac-check` runs for it, in words
bun tools/ci-plan/replay.ts 200               # what it would have run for the last 200 commits on main
bun tools/ci-plan/guard.ts                    # the assumptions below, checked against the code
bun test tools/ci-plan                        # the rules' tests
```

## How a change becomes a plan

1. **Files to crates** (`rules.ts`, `decide.ts`). The first line that matches a file decides:

   | A changed file | Means |
   |---|---|
   | `.github/**`, `xtask/**`, `tools/ci-plan/**`, the root `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, `deny.toml`, `clippy.toml`, `rustfmt.toml`, `.cargo/**`, `vendor/**`, `.gitattributes` | **everything** |
   | `crates/<crate>/fuzz/**` | that crate's fuzz targets, and that crate's own tests (they read the seeds) |
   | anything else inside a crate's folder (sources, tests, test data, notes, `web-dist`) | that crate changed |
   | `docs/**`, a root `*.md`, `LICENSE`, `NOTICE`, `.gitignore`, `justfile`, `.prototools`, `packaging/**`, `bench/**`, `interop/**`, the oracles and generators under `tools/`, `web/README.md` | nothing: no job reads them |
   | `web/**` | the `web` job, and kafka-console's own tests (they hash the sources against the committed bundle) |
   | `tools/module-oracle/**` | doze-broker's own tests (they include its goldens) |
   | `tools/check-kafka-trees.ts` | the `check` job, with no Rust step |
   | `.githooks/**` | xtask's own tests (they run the hooks' shell test) |
   | **anything no line places** | **everything**, so a new top-level folder is never silently skipped |

   The diff is taken with `--no-renames`: a moved file counts at its old path too.
2. **Crates to affected crates** (`graph.ts`). A changed crate reaches every crate that depends on it, through the
   graph in `Cargo.lock` (normal, dev and build edges). There is no test-only shortcut: a crate's tests and test data
   count as the crate, because other crates' tests read them (doze-broker reads kafka-server's TLS fixtures; the
   console's recorder test reads four crates' sources). A crate retested for a file only its own tests read (the rows
   above that say "own tests") does not pull in the crates that depend on it.
3. **Affected crates to jobs:**

   | Job | Runs when |
   |---|---|
   | check; macos-check | any crate is affected; they lint, test and document those crates, and run a crate's own steps (the lean build, TLS, the storage simulation) when that crate is among them. check also runs alone for `tools/check-kafka-trees.ts` |
   | windows | any crate is affected (`cargo check` of the workspace) |
   | windows-kafka | a group's crate is affected; only those groups run (`WINDOWS_GROUPS` in `decide.ts`) |
   | modules; macos-modules | doze-broker is affected (every crate but xtask reaches it) |
   | weight-kafka | a crate doze-broker is *built* from changed: its normal and build dependencies, and only their own files (the console's web sources reach the binary through `web-dist`, which is kafka-console's) |
   | web | `web/**` changed, or kafka-console did (it holds the bundle, and writes the API types `web/` compiles against) |
   | supply-chain | a crate's `Cargo.toml` changed (the root manifest, `Cargo.lock` and `deny.toml` run everything) |
   | fuzz | a fuzzed crate or a crate it is built from changed, or its fuzz folder did; only those crates' targets |

   **The `macos-*` names are not CI jobs.** CI has no macOS job, because GitHub rarely has a Mac free. They are the parts of
   `cargo xtask mac-check` (`MAC_CHECKS` in `decide.ts`), planned by the same rules into the plan's `mac`, apart from
   its `jobs`, so `all-green` never looks for them. `plan.ts --mac-checks` prints them as words, a line each:
   `macos-modules` is a part whole, `macos-check:<crate>` a part for one crate. mac-check runs those words and stamps the
   ones that passed, and `.githooks/pre-push` wants every one of them in the stamp.

`all-green`, the check main requires, fails if any job the plan wanted did not pass, or if a job ran that the plan
skipped.

## What keeps it honest

- **`guard.ts`**, which `check.sh` runs, fails when the planner's crate graph is not the one `cargo metadata` gives, or
  when a crate reads a path outside its folder that no rule ties back to it (a change there would skip that crate).
- **The tests** pin each rule on a made-up workspace with this repository's shape.
- **The merge queue** runs every job over every crate on main plus the change: nothing reaches main on a plan alone.
- **The nightly run** runs everything too (no macOS), fuzzes each target for a minute and checks today's advisories. It finds what
  a plan can miss, opens "Nightly CI is red" when it fails, and is the only run that saves the build caches.
- **`ci-all`**: the label on a pull request makes every `ci` run a full one.

A planned check lints and tests a few crates with `-p`, where the full run uses `--workspace`. Cargo then unifies
features over fewer crates, so a crate that only compiled because another member turned a feature on can fail a planned
run that the full run passes. That is a real defect in the crate's manifest: name the feature there.

## Adding things

- **A new crate:** nothing to do; the graph comes from `Cargo.lock`. Give its tests a windows-kafka group if they
  should run on Windows.
- **A crate that reads a file outside its folder:** add an `EXTRA` line in `rules.ts`. The guard tells you which.
- **A new top-level file or folder:** give it a line in `rules.ts`, or it runs everything.
- **A new fuzz target:** nothing to do. `fuzz.sh` finds targets on disk.
- **A new CI job:** give it a rule in `decide.ts` (and a name in `JOBS`), a `run_<job>` output on `plan` in `ci.yml`,
  an `if:` on the job, and a place in `all-green`'s `needs`.
