// What the planner would have run for the commits already on main: each commit against its first parent (a merged pull
// request is its merge commit, so its whole change counts once).
//
//   bun tools/ci-plan/replay.ts [count] [--rows]     (default 200, from origin/main; --rows lists every commit)
//
// The rules are today's and so are the fuzz workspaces; the crate graph is each commit's own. Minutes are each job's time
// in a full run of 2026-12-06 (cold of that pull request's changes, warm of main's cache); they compare plans, they are
// not a forecast (a check over a few crates is counted as a whole one).
import { JOBS } from "./decide";
import { planFor } from "./plan";

const MINUTES: Record<string, number> = {
  check: 17, "macos-check": 28, windows: 2, "windows-kafka": 3 + 3 + 7 + 5 + 2, modules: 1 + 1 + 2,
  "weight-kafka": 5, web: 1, "supply-chain": 1, fuzz: 14,
};
const TODAY = Object.values(MINUTES).reduce((a, b) => a + b, 0);

const args = process.argv.slice(2);
const count = Number(args.find((a) => /^\d+$/.test(a)) ?? 200);
const git = (...a: string[]) => Bun.spawnSync(["git", ...a], { stdout: "pipe" }).stdout.toString().trim();
const commits = git("log", "--first-parent", `-${count}`, "--format=%H %h %s", "origin/main").split("\n").filter(Boolean);
const ran = new Map<string, number>(JOBS.map((j) => [j, 0]));
const rows: string[] = [];
let full = 0;
let none = 0;
let empty = 0;
const scopes = { all: 0, crates: 0, none: 0 };
let total = 0;
let replayed = 0;
for (const line of commits) {
  const [sha, short, ...subject] = line.split(" ");
  let p: ReturnType<typeof planFor>;
  try {
    p = planFor(`${sha}^1`, sha);
  } catch (e) {
    rows.push(`| ${short} | error | ${String(e).slice(0, 80)} |`);
    continue;
  }
  replayed++;
  const jobs = Object.entries(p.jobs).filter(([, j]) => j.run).map(([name]) => name);
  for (const name of jobs) ran.set(name, (ran.get(name) ?? 0) + 1);
  total += jobs.reduce((a, name) => a + (MINUTES[name] ?? 0), 0);
  if (p.full) full++;
  if (p.jobs.check.run) scopes[p.checkScope]++;
  if (!jobs.length) none++;
  const touched = git("diff", "--name-only", "--no-renames", `${sha}^1`, sha) !== "";
  if (!touched) empty++;
  rows.push(`| ${short} | ${subject.join(" ").slice(0, 60)} | ${p.full ? `everything: ${p.why.slice(0, 60)}` : jobs.length ? jobs.join(" ") : touched ? "nothing (docs or notes only)" : "nothing (the commit changes no file here)"} |`);
}
if (args.includes("--rows")) console.log(`| Commit | Subject | Runs |\n|---|---|---|\n${rows.join("\n")}\n`);
console.log(`${replayed} commits on main, each against its first parent. Today every one runs all ${JOBS.length} jobs.`);
console.log(`Planned: ${full} run everything, ${replayed - full - none} run some, ${none} run no job (${none - empty} change only docs or notes; ${empty} change no file: merges the history split left empty).\n`);
console.log("| Job | Planned runs | Today |\n|---|---|---|");
for (const [name, k] of ran) console.log(`| ${name} | ${k} | ${replayed} |`);
console.log(`\ncheck and macos-check: ${scopes.all} runs over every crate, ${scopes.crates} over the affected crates only, ${scopes.none} with no Rust step.`);
console.log(`Runner-minutes per commit: about ${Math.round(total / Math.max(replayed, 1))} planned against ${TODAY} today.`);
