// What a changed file means for CI. A file inside a crate's folder changes that crate (and so every crate that depends on
// it). Everything else is decided here, and a path no rule names runs everything: a new top-level folder is never
// silently skipped.

/** Paths that change how everything builds or is checked: any of them runs the whole CI. */
export const EVERYTHING: RegExp[] = [
  /^\.github\//, // the workflows and their scripts
  /^xtask\//, // gates, lint-size, fuzz-check, weight and its limits
  /^tools\/ci-plan\//, // the planner itself
  /^Cargo\.toml$/, // members, lints, profiles, the SDK's tag
  /^Cargo\.lock$/,
  /^rust-toolchain\.toml$/,
  /^deny\.toml$/,
  /^clippy\.toml$/,
  /^rustfmt\.toml$/,
  /^\.cargo\//,
  /^vendor\//, // the [patch]ed protocol crate, under every crate
  /^\.gitattributes$/, // line endings of what the tests compare byte for byte
];

/** Paths no build, test or check reads: docs, notes, and the tools a person runs against real Kafka. */
export const INERT: RegExp[] = [
  /^docs\//,
  /^[^/]+\.md$/, // README.md, CONTRIBUTING.md, SECURITY.md, AGENTS.md, CLAUDE.md
  /^LICENSE$/,
  /^NOTICE$/,
  /^\.gitignore$/,
  /^justfile$/, // a person's shortcuts; CI never runs `just`
  /^\.prototools$/, // pins `just` only
  /^packaging\//, // read by the release workflow only
  /^bench\//, // benchmarks against Apache Kafka, run by hand
  /^interop\//, // the client suites, run by hand
  /^tools\/release-mac\//, // the macOS release's scripts: check.sh runs their tests on every change
  // Oracles, replays and generators run by hand (Java, Go, bun); the one crates read is in EXTRA below.
  /^tools\/(kafka-oracle|kafka-replay|kip890-oracle|old-profiles-oracle|registry-diff|wire-tail-oracle)\//,
  /^tools\/(gen-crypto-vectors|scram-vector)\.ts$/,
  /^web\/README\.md$/, // left out of the bundle's source hash
];

/** Files outside a crate's folder that a crate's own tests read, or that one job's step reads. Such a change retests the
 * named crates alone (nothing that depends on them is built from these files) and runs the named jobs.
 * `bun tools/ci-plan/guard.ts` fails when a crate starts reading a path outside its folder that no line here covers. */
export const EXTRA: { path: RegExp; members: string[]; jobs: string[]; why: string }[] = [
  { path: /^web\//, members: ["kafka-console"], jobs: ["web"], why: "the console's sources: the web job builds them, and kafka-console's tests hash them against the committed bundle" },
  { path: /^tools\/module-oracle\//, members: ["doze-broker"], jobs: [], why: "the module oracle's corpus and goldens, which doze-broker's module tests include" },
  { path: /^tools\/check-kafka-trees\.ts$/, members: [], jobs: ["check"], why: "check.sh runs it" },
  { path: /^\.githooks\//, members: ["xtask"], jobs: [], why: "xtask's test runs the hooks' shell test" },
];
