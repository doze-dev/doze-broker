// The planner's rules, on a made-up workspace with this repository's shape: kafka-wire under everything; kafka-auth
// beside it; kafka-storage <- kafka-meta <- kafka-broker <- kafka-server <- kafka-console <- doze-broker; kafka-registry on
// auth and meta, used by the console; kafka-leaf, which nothing uses (made up: the
// repository has no such crate today, the rule is still tested); xtask. Fuzzed: wire, auth, storage, registry,
// console.
import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { type Change, decide, JOBS, MAC_CHECKS, WINDOWS_GROUPS } from "./decide";
import { closure, parseLock, workspace } from "./graph";
import { DIFF } from "./plan";
import { EVERYTHING, EXTRA, INERT } from "./rules";

const GRAPH: Record<string, { deps: string[]; dev?: string[] }> = {
  "kafka-wire": { deps: [] },
  "kafka-auth": { deps: [] },
  "kafka-storage": { deps: ["kafka-wire"] },
  "kafka-meta": { deps: ["kafka-storage", "kafka-wire"] },
  "kafka-broker": { deps: ["kafka-auth", "kafka-meta", "kafka-storage", "kafka-wire"] },
  "kafka-server": { deps: ["kafka-auth", "kafka-broker", "kafka-storage", "kafka-wire"] },
  "kafka-registry": { deps: ["kafka-auth", "kafka-meta"], dev: ["kafka-storage"] },
  "kafka-console": { deps: ["kafka-auth", "kafka-broker", "kafka-registry", "kafka-server", "kafka-storage", "kafka-wire"] },
  "doze-broker": { deps: ["kafka-auth", "kafka-broker", "kafka-console", "kafka-meta", "kafka-registry", "kafka-server", "kafka-storage", "kafka-wire"] },
  "kafka-leaf": { deps: ["kafka-storage", "kafka-wire"] },
  xtask: { deps: [] },
};
const LOCK = `version = 4\n${Object.entries(GRAPH)
  .map(([n, g]) => `[[package]]\nname = "${n}"\nversion = "0.0.0"\ndependencies = ${JSON.stringify([...g.deps, ...(g.dev ?? []), "bytes"])}\n`)
  .join("")}[[package]]\nname = "bytes"\nversion = "1.0.0"\nsource = "registry+https://github.com/rust-lang/crates.io-index"\nchecksum = "bb"\n`;
const manifest = (name: string) =>
  `[package]\nname = "${name}"\n[dependencies]\n${GRAPH[name].deps.map((d) => `${d} = { path = "../${d}" }`).join("\n")}\n[dev-dependencies]\n${(GRAPH[name].dev ?? []).map((d) => `${d} = { path = "../${d}" }`).join("\n")}\n`;
const ws = workspace(parseLock(LOCK), new Map(Object.keys(GRAPH).map((n) => [n === "xtask" ? "xtask" : `crates/${n}`, manifest(n)])));
const FUZZ = ["kafka-auth", "kafka-console", "kafka-registry", "kafka-storage", "kafka-wire"];
const plan = (files: string[], more: Partial<Change> = {}) => decide(ws, FUZZ, { files, ...more });
const ran = (p: ReturnType<typeof plan>) => Object.entries(p.jobs).filter(([, j]) => j.run).map(([n]) => n);
/** The parts of `cargo xtask mac-check` the plan asks a Mac for. */
const mac = (p: ReturnType<typeof plan>) => MAC_CHECKS.filter((n) => p.mac[n].run);
const ALL = [...JOBS];

describe("the graph", () => {
  test("every crate that depends on a crate, directly or not", () => {
    expect([...(ws.rdeps.get("kafka-registry") ?? [])].sort()).toEqual(["doze-broker", "kafka-console"]);
    expect([...(ws.rdeps.get("kafka-wire") ?? [])].sort()).toEqual(Object.keys(GRAPH).filter((n) => !["kafka-wire", "kafka-auth", "xtask"].includes(n)).sort());
  });
  test("a dev-dependency is an edge for tests and not for the binary", () => {
    expect(ws.deps.get("kafka-registry")?.has("kafka-storage")).toBe(true);
    expect(ws.builds.get("kafka-registry")?.has("kafka-storage")).toBe(false);
    expect(closure(ws, "doze-broker", "builds").has("kafka-leaf")).toBe(false);
  });
});

describe("everything", () => {
  test.each([
    ".github/workflows/ci.yml", ".github/workflows/modules-release.yml", ".github/ci/check.sh", "xtask/src/gates.rs", "xtask/weight-limits.txt",
    "Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "deny.toml", "tools/ci-plan/rules.ts", "clippy.toml", "rustfmt.toml",
    ".cargo/config.toml", "vendor/kafka-protocol/src/lib.rs", ".gitattributes",
  ])("%s runs every job over every crate", (f) => {
    const p = plan([f]);
    expect(p.full).toBe(true);
    expect(ran(p)).toEqual(ALL);
    expect(p.crates).toEqual(Object.keys(GRAPH).sort());
    expect(p.checkScope).toBe("all");
    expect(p.windowsGroups).toEqual(WINDOWS_GROUPS.map((g) => g.group));
    expect(p.fuzz).toEqual(FUZZ);
  });
  test("a file no rule places runs everything, and is named", () => {
    const p = plan(["docs/README.md", "newfolder/thing.txt"]);
    expect(p.full).toBe(true);
    expect(p.unplaced).toEqual(["newfolder/thing.txt"]);
    expect(p.why).toContain("newfolder/thing.txt");
    expect(ran(p)).toEqual(ALL);
  });
  test("a file in crates/ that belongs to no crate, a tool nobody listed, a new dotfile: all unplaced", () => {
    for (const f of ["crates/README.md", "tools/new-oracle/run.sh", ".editorconfig", "web2/x.ts"]) expect(plan([f]).full).toBe(true);
  });
  test("a forced run (the merge queue, the nightly run, ci-all) is everything even with no change", () => {
    const p = plan([], { full: "the merge queue" });
    expect(ran(p)).toEqual(ALL);
    expect(p.why).toBe("the merge queue");
  });
  test("one everything-file among selective ones still runs everything", () => {
    expect(ran(plan(["docs/README.md", "crates/kafka-leaf/src/lib.rs", "deny.toml"]))).toEqual(ALL);
  });
});

describe("docs and notes", () => {
  test.each(["README.md", "AGENTS.md", "CLAUDE.md", "SECURITY.md", "CONTRIBUTING.md", "docs/kafka/running.md", "docs/architecture.md", "LICENSE", "NOTICE", "justfile", ".gitignore", ".prototools", "packaging/kafka/README.md", "bench/kafka/run.sh", "interop/go/main.go", "tools/kafka-replay/wire.go", "tools/scram-vector.ts", "web/README.md"])("%s runs no job", (f) => {
    const p = plan([f]);
    expect(p.full).toBe(false);
    expect(ran(p)).toEqual([]);
    expect(p.checkScope).toBe("none");
  });
  test("no change at all runs no job", () => {
    expect(ran(plan([]))).toEqual([]);
  });
  test("a note inside a crate is that crate's change, not a doc (a test may read it)", () => {
    expect(plan(["crates/kafka-wire/tests/data/README.md"]).crates).toContain("kafka-wire");
  });
});

describe("a crate's change", () => {
  test("the top crate alone: every job that builds or tests it, nothing that fuzzes", () => {
    const p = plan(["crates/doze-broker/src/main.rs"]);
    expect(p.crates).toEqual(["doze-broker"]);
    expect(ran(p)).toEqual(["check", "windows", "windows-kafka", "modules", "weight-kafka"]);
    expect(p.windowsGroups).toEqual(["module"]);
    expect(p.fuzz).toEqual([]);
    expect(p.checkScope).toBe("crates");
  });
  test("the registry reaches the console and the binary, and its own fuzzers and the console's", () => {
    const p = plan(["crates/kafka-registry/src/lib.rs"]);
    expect(p.crates).toEqual(["doze-broker", "kafka-console", "kafka-registry"]);
    expect(p.windowsGroups).toEqual(["wire-auth-registry", "server-console", "module"]);
    expect(p.fuzz).toEqual(["kafka-console", "kafka-registry"]);
    expect(ran(p)).toEqual(["check", "windows", "windows-kafka", "modules", "weight-kafka", "fuzz"]);
  });
  test("the wire crate reaches every crate but auth and xtask, every group and every fuzzer but auth's", () => {
    const p = plan(["crates/kafka-wire/src/frame.rs"]);
    expect(p.crates).toEqual(Object.keys(GRAPH).filter((n) => !["kafka-auth", "xtask"].includes(n)).sort());
    expect(p.windowsGroups).toEqual(WINDOWS_GROUPS.map((g) => g.group));
    expect(p.fuzz).toEqual(["kafka-console", "kafka-registry", "kafka-storage", "kafka-wire"]);
  });
  test("a test file is a change like any other: the crates that depend on it are retested (their tests may read it)", () => {
    expect(plan(["crates/kafka-server/tests/tls-fixtures/cert.pem"]).crates).toEqual(["doze-broker", "kafka-console", "kafka-server"]);
    expect(plan(["crates/kafka-broker/src/groups/tests.rs"]).crates).toContain("kafka-console");
  });
  test("a crate nothing ships: tested, not weighed, no module run", () => {
    const p = plan(["crates/kafka-leaf/src/lib.rs"]);
    expect(ran(p)).toEqual(["check", "windows"]);
    expect(p.windowsGroups).toEqual([]);
  });
  test("a crate's manifest also runs supply-chain", () => {
    expect(ran(plan(["crates/kafka-auth/Cargo.toml"]))).toContain("supply-chain");
    expect(ran(plan(["crates/kafka-auth/src/lib.rs"]))).not.toContain("supply-chain");
  });
  test("a moved file counts at both paths (the diff is taken without rename detection)", () => {
    expect(DIFF).toContain("--no-renames");
    expect(plan(["crates/kafka-auth/src/a.rs", "docs/a.rs"]).crates).toContain("kafka-auth");
  });
});

describe("the console", () => {
  test("web sources: the web job, and kafka-console's tests alone (they hash the sources against the bundle)", () => {
    const p = plan(["web/src/pages/home.tsx"]);
    expect(p.crates).toEqual(["kafka-console"]);
    expect(ran(p)).toEqual(["check", "windows", "windows-kafka", "web"]);
    expect(p.windowsGroups).toEqual(["server-console"]);
    expect(p.fuzz).toEqual([]);
  });
  test("the committed bundle is kafka-console's own file: the binary is rebuilt, weighed and booted, and web checks the bundle", () => {
    const p = plan(["web/src/pages/home.tsx", "crates/kafka-console/web-dist/index.html", "crates/kafka-console/web-dist/source-hash.txt"]);
    expect(p.crates).toEqual(["doze-broker", "kafka-console"]);
    expect(ran(p)).toEqual(["check", "windows", "windows-kafka", "modules", "weight-kafka", "web", "fuzz"]);
    expect(p.fuzz).toEqual(["kafka-console"]);
  });
  test("a bundle edited by hand, with no source change, still runs web (which rebuilds and compares it)", () => {
    expect(ran(plan(["crates/kafka-console/web-dist/index.html"]))).toContain("web");
  });
  test("the console's Rust (it writes the API types web/ compiles against) runs web", () => {
    expect(ran(plan(["crates/kafka-console/src/api/types.rs"]))).toContain("web");
  });
});

describe("fuzz folders and files outside the crates", () => {
  test("a fuzz folder: its targets, and its crate's tests alone (they read the seeds)", () => {
    const p = plan(["crates/kafka-wire/fuzz/seeds/fuzz_frame/a"]);
    expect(p.crates).toEqual(["kafka-wire"]);
    expect(p.fuzz).toEqual(["kafka-wire"]);
    expect(ran(p)).toEqual(["check", "windows", "windows-kafka", "fuzz"]);
    expect(ran(plan(["crates/kafka-wire/fuzz/Cargo.toml"]))).toContain("supply-chain");
  });
  test("a crate a fuzz manifest names, which the fuzzed crate does not itself use, runs that fuzzer", () => {
    const p = plan(["crates/kafka-leaf/src/lib.rs"], { fuzzDeps: { "kafka-auth": ["kafka-auth", "kafka-leaf"] } });
    expect(p.fuzz).toEqual(["kafka-auth"]);
  });
  test("the module oracle's goldens: doze-broker's tests and the module run, no weight", () => {
    const p = plan(["tools/module-oracle/kafka/golden.jsonl"]);
    expect(p.crates).toEqual(["doze-broker"]);
    expect(ran(p)).toEqual(["check", "windows", "windows-kafka", "modules"]);
  });
  test("the tree check's script: check alone, with no Rust step", () => {
    const p = plan(["tools/check-kafka-trees.ts"]);
    expect(ran(p)).toEqual(["check"]);
    expect(p.checkScope).toBe("none");
  });
  test("the hooks: xtask's tests (they run the hooks' shell test)", () => {
    const p = plan([".githooks/pre-push"]);
    expect(p.crates).toEqual(["xtask"]);
    expect(ran(p)).toEqual(["check", "windows"]);
  });
});

describe("macOS: checked on a Mac, never in CI", () => {
  test("no macOS part is a job of the plan, whatever changed", () => {
    for (const p of [plan(["crates/doze-broker/src/main.rs"]), plan([], { full: "the nightly run" })]) expect(Object.keys(p.jobs)).toEqual(ALL);
  });
  test("any crate asks for the lint and tests there, doze-broker for the module too", () => {
    expect(mac(plan(["crates/doze-broker/src/main.rs"]))).toEqual(["macos-check", "macos-modules"]);
    // In words: macos-check for each crate the change reaches, macos-modules whole, and both whole when everything runs.
    const words = plan(["crates/doze-broker/src/main.rs"]).macWords;
    expect(words).toContain("macos-check:doze-broker");
    expect(words).not.toContain("macos-check");
    expect(words.at(-1)).toBe("macos-modules");
    expect(plan(["Cargo.lock"]).macWords).toEqual([...MAC_CHECKS]);
    expect(plan(["README.md"]).macWords).toEqual([]);
    expect(mac(plan(["crates/kafka-leaf/src/lib.rs"]))).toEqual(["macos-check"]);
    expect(mac(plan([".githooks/pre-push"]))).toEqual(["macos-check"]);
  });
  test("a file that runs everything asks for all of it; docs, and a tool only check runs, for nothing", () => {
    for (const f of ["Cargo.lock", ".github/ci/modules.sh", "newfolder/thing.txt"]) expect(mac(plan([f]))).toEqual([...MAC_CHECKS]);
    for (const f of ["README.md", "tools/check-kafka-trees.ts"]) expect(mac(plan([f]))).toEqual([]);
  });
});

describe("ci.yml", () => {
  const yml = Bun.YAML.parse(readFileSync(join(import.meta.dir, "../../.github/workflows/ci.yml"), "utf8")) as { jobs: Record<string, { if?: string; needs?: string | string[]; outputs?: Record<string, string>; "runs-on": string; strategy?: unknown }> };
  test("no job runs on macOS", () => {
    for (const [name, j] of Object.entries(yml.jobs)) expect(`${name} ${JSON.stringify([j["runs-on"], j.strategy])}`).not.toMatch(/macos|darwin/i);
  });
  test("every planned job is a job that asks the plan, and all-green waits for it", () => {
    for (const j of ALL) {
      const key = `run_${j.replaceAll("-", "_")}`;
      expect(yml.jobs[j]?.if).toBe(`needs.plan.outputs.${key} == 'true'`);
      expect(yml.jobs[j]?.needs).toBe("plan");
      expect(Object.keys(yml.jobs.plan.outputs ?? {})).toContain(key);
    }
  });
  test("no job runs outside the plan", () => {
    expect(Object.keys(yml.jobs).sort()).toEqual([...ALL, "gate", "plan", "all-green", "nightly-report"].sort());
    expect([...(yml.jobs["all-green"].needs as string[])].sort()).toEqual([...ALL, "gate", "plan"].sort());
  });
});

describe("the rules", () => {
  test("no path is both inert and something a rule acts on", () => {
    for (const f of ["web/README.md"]) expect(INERT.some((r) => r.test(f))).toBe(true);
    for (const f of [".github/x", "xtask/x", "vendor/x", "Cargo.lock", "tools/ci-plan/x"]) {
      expect(EVERYTHING.some((r) => r.test(f))).toBe(true);
      expect(INERT.some((r) => r.test(f))).toBe(false);
    }
  });
  test("every job EXTRA names is a job, and every Windows group's crates are in the workspace", () => {
    for (const e of EXTRA) for (const j of e.jobs) expect(ALL).toContain(j as (typeof ALL)[number]);
    for (const g of WINDOWS_GROUPS) for (const c of g.crates) expect(ws.dirs.has(c)).toBe(true);
  });
  test("every plan names every job", () => {
    expect(Object.keys(plan([]).jobs)).toEqual(ALL);
    expect(Object.keys(plan(["Cargo.lock"]).jobs)).toEqual(ALL);
  });
});
