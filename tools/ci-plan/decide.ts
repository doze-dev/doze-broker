// From what changed to what CI runs: pure, so the tests and the replay of old commits can call it with made-up or
// historical input.
import { closure, type Workspace } from "./graph";
import { EVERYTHING, EXTRA, INERT } from "./rules";

export type Change = {
  files: string[];
  /** Each fuzz workspace's crates, as its own fuzz/Cargo.toml names them by path. */
  fuzzDeps?: Record<string, string[]>;
  /** Run everything whatever changed (the merge queue, the nightly run, a manual run, the `ci-all` label). */
  full?: string;
};

export type JobPlan = { run: boolean; why: string };
export type Plan = {
  full: boolean;
  why: string;
  /** Crates to lint and test: the changed ones and every crate that depends on them. All of them when `full`. */
  crates: string[];
  changed: string[];
  jobs: Record<string, JobPlan>;
  /** The parts of `cargo xtask mac-check` the change reaches. No CI job runs them, so they are not in `jobs`: when any
   * of them runs, `.githooks/pre-push` asks for a Mac's stamp (`plan.ts --mac-checks`). */
  mac: Record<MacCheck, JobPlan>;
  /** Those parts as `cargo xtask mac-check` is asked for them (`plan.ts --mac-checks`), in words: `macos-check` is that part
   * whole, `macos-check:<crate>` that part for one crate, narrowed as CI's plan narrowed the job. A Mac's stamp holds the
   * same words, and `.githooks/pre-push` wants every one of them. */
  macWords: string[];
  /** What check.sh lints and tests: every crate, the affected ones, or no Rust at all (its other steps still run). */
  checkScope: "all" | "crates" | "none";
  /** The windows-kafka groups to run. */
  windowsGroups: string[];
  /** Fuzz crates (crates/<name>/fuzz) whose targets run. */
  fuzz: string[];
  /** Files no rule placed (each one made the run full). */
  unplaced: string[];
};

/** The binary the weight job measures and the module job boots. */
export const BINARY = "doze-kafka";

/** ci.yml's windows-kafka groups: the broker's tests on Windows, side by side. A group runs when one of its crates is
 * affected. */
export const WINDOWS_GROUPS: { group: string; crates: string[] }[] = [
  { group: "storage", crates: ["kafka-storage", "kafka-meta"] },
  { group: "wire-auth-registry", crates: ["kafka-wire", "kafka-auth", "kafka-registry"] },
  { group: "broker", crates: ["kafka-broker"] },
  { group: "server-console", crates: ["kafka-server", "kafka-console"] },
  { group: "module", crates: ["doze-kafka"] },
];

/** The job names, in ci.yml's order. */
export const JOBS = ["check", "windows", "windows-kafka", "modules", "weight-kafka", "web", "supply-chain", "fuzz"] as const;

/** What only a Mac can check, by part. CI has no macOS job for any event (owner 2026-12-24: GitHub rarely has a Mac
 * runner free); these were its `macos-check` and the macOS leg of `modules`. The same rules plan them, apart from the
 * jobs, and `cargo xtask mac-check` runs both (xtask/src/mac_check.rs, held to this list by its test). */
export const MAC_CHECKS = ["macos-check", "macos-modules"] as const;
export type MacCheck = (typeof MAC_CHECKS)[number];

/** Which member's folder holds a file, if any (the longest folder that is a prefix). */
function owner(ws: Workspace, file: string): string | undefined {
  let best: string | undefined;
  let len = -1;
  for (const [name, dir] of ws.dirs) if ((file === dir || file.startsWith(`${dir}/`)) && dir.length > len) (best = name), (len = dir.length);
  return best;
}

export function decide(ws: Workspace, fuzzCrates: string[], c: Change): Plan {
  const all = [...ws.dirs.keys()].sort();
  /** Crates whose own files changed: they and every crate that depends on them are affected. */
  const direct = new Set<string>();
  /** Crates retested alone: only something their own tests read changed (a fuzz folder, a path in EXTRA). */
  const local = new Set<string>();
  /** Jobs a changed file outside the crates names (EXTRA). */
  const named = new Set<string>();
  const fuzzTouched = new Set<string>();
  const unplaced: string[] = [];
  let full = c.full;
  let manifest = false;
  for (const f of c.files) {
    if (f === "Cargo.toml" || f.endsWith("/Cargo.toml")) manifest = true;
    if (EVERYTHING.some((r) => r.test(f))) {
      full ??= `${f} changed (it decides how everything builds or is checked)`;
      continue;
    }
    const o = owner(ws, f);
    if (o) {
      // A fuzz folder is a workspace of its own: a change there runs its targets and retests its crate (whose tests read
      // the seeds), not the crates that depend on it.
      if (f.startsWith(`${ws.dirs.get(o)}/fuzz/`)) (fuzzTouched.add(o), local.add(o));
      else direct.add(o);
      continue;
    }
    if (INERT.some((r) => r.test(f))) continue;
    const extra = EXTRA.filter((e) => e.path.test(f));
    for (const e of extra) {
      for (const m of e.members) local.add(m);
      for (const jn of e.jobs) named.add(jn);
    }
    if (!extra.length) unplaced.push(f);
  }
  if (unplaced.length) full ??= `no rule places ${unplaced.slice(0, 3).join(", ")}${unplaced.length > 3 ? "…" : ""}`;

  /** Crates whose compiled code can differ: the changed ones and every crate that depends on them. */
  const rebuilt = new Set<string>();
  for (const d of direct) {
    rebuilt.add(d);
    for (const r of ws.rdeps.get(d) ?? []) rebuilt.add(r);
  }
  /** Crates to lint and test: the rebuilt ones, and those whose tests read something that changed. */
  const affected = new Set(rebuilt);
  for (const d of local) if (ws.dirs.has(d)) affected.add(d);
  const isFull = full !== undefined;
  const crates = isFull ? all : [...affected].sort();
  const has = (n: string) => isFull || affected.has(n);
  const rust = crates.length > 0;
  const job = (run: boolean, why: string, whyNot: string): JobPlan => ({ run: isFull || run, why: isFull ? "everything" : run ? why : whyNot });
  const j: Record<string, JobPlan> = {};
  const n = `${crates.length} crate${crates.length === 1 ? "" : "s"} affected`;

  j.check = job(rust || named.has("check"), rust ? n : "a tool check.sh runs changed", "no crate or checked tool changed");
  j.windows = job(rust, n, "no crate affected");
  const groups = WINDOWS_GROUPS.filter((g) => g.crates.some(has)).map((g) => g.group);
  j["windows-kafka"] = job(groups.length > 0, `groups ${groups.join(", ")}`, "no crate of any group affected");
  j.modules = job(has(BINARY), `${BINARY} affected`, `${BINARY} not affected`);
  const mac: Plan["mac"] = { "macos-check": job(rust, n, "no crate affected"), "macos-modules": j.modules };
  // What the binary is built from: its normal and build dependencies only, and only a change to a crate's own files (a
  // fuzz folder, the console's web sources or an oracle's goldens never reach a binary; the bundle in web-dist does,
  // and it is one of kafka-console's own files).
  const shipped = new Set([BINARY, ...closure(ws, BINARY, "builds")]);
  j["weight-kafka"] = job([...direct].some((d) => shipped.has(d)), `a crate ${BINARY} is built from changed`, `nothing ${BINARY} is built from changed`);
  j.web = job(named.has("web") || direct.has("kafka-console"), named.has("web") ? "the console's web sources changed" : "kafka-console changed (it holds the committed bundle)", "neither web/ nor kafka-console changed");
  j["supply-chain"] = job(manifest, "a Cargo.toml changed", "no manifest changed (the nightly run checks new advisories)");
  // A fuzz crate runs when it or a crate it is built from changed, when its fuzz folder changed, or when a crate its own
  // fuzz manifest names did. (A file only a crate's tests read, such as the console's web sources, reaches no fuzz target.)
  const fuzz = isFull ? [...fuzzCrates] : fuzzCrates.filter((f) => rebuilt.has(f) || fuzzTouched.has(f) || (c.fuzzDeps?.[f] ?? []).some((d) => rebuilt.has(d)));
  j.fuzz = job(fuzz.length > 0, `targets of ${fuzz.join(", ")}`, "no fuzzed crate affected (the nightly run fuzzes everything)");

  return {
    full: isFull,
    why: isFull ? (full as string) : affected.size ? `${new Set([...direct, ...local]).size} crates changed, ${affected.size} affected with their dependents` : "no crate affected",
    crates,
    changed: [...new Set([...direct, ...local])].filter((d) => ws.dirs.has(d)).sort(),
    jobs: j,
    mac,
    macWords: MAC_CHECKS.filter((n) => mac[n].run).flatMap((n) => (n === "macos-check" && !isFull ? crates.map((c) => `${n}:${c}`) : [n])),
    checkScope: isFull ? "all" : rust ? "crates" : "none",
    windowsGroups: groups,
    fuzz,
    unplaced,
  };
}
