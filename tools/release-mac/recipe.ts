// doze-broker's macOS files: the kafka module's program and the standalone broker, by the commands modules-release.yml's
// `build` job ran on GitHub's macOS runner until 2026-12-24, in their order and with their flags. The workflow's `package`
// and `standalone` jobs make the archives of them, as they do for Linux.
import { copyFileSync, mkdtempSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { type Build, type Recipe } from "./rules";

const MODULE = "doze-module-kafka-aarch64-apple-darwin";
const STANDALONE = "doze-broker-aarch64-apple-darwin";
/** What each is signed as: fixed, so that macOS knows a program over its versions. */
const IDENTIFIERS = { [MODULE]: "dev.doze.broker.module", [STANDALONE]: "dev.doze.broker" };
const TESTS = "the module's tests, acceptance included";
const SAYS = "both programs run, and say their version";
const SMOKE = "the standalone broker starts, takes a connection, and serves no console or schema registry";

export const recipe: Recipe = {
  repository: "doze-dev/doze-broker",
  workflow: "modules-release.yml",
  team: "Z9AK4CUVYU",
  module: "kafka",
  version: (tag) => /^module\/kafka\/v(\d+\.\d+\.\d+)$/.exec(tag)?.[1],
  tag: (v) => `module/kafka/v${v}`,
  treeVersion: () => "0.0.0", // the version is the tag's alone
  files: () => [MODULE, STANDALONE],
  checks: [TESTS, SAYS, SMOKE],
  programs: (dir) => [MODULE, STANDALONE].map((name) => ({ name, bytes: readFileSync(join(dir, name)), newestMacos: "11.0", identifier: IDENTIFIERS[name] })),
  env: { RUSTFLAGS: "-D warnings", CARGO_INCREMENTAL: "0", DOZE_ACCEPTANCE: "1" },
  targets: [],

  async build(b) {
    const version = { DOZE_BROKER_VERSION: b.version };
    const built = join(b.src, "target/release/doze-broker");
    await b.check(TESTS, () => b.run(["cargo", "test", "--locked", "-p", "doze-broker", "--bins", "--test", "module_boot", "--no-fail-fast", "--", "--nocapture"]));
    await b.run(["cargo", "build", "--locked", "--profile", "release", "-p", "doze-broker"], version);
    copyFileSync(built, join(b.out, MODULE));
    // The lean build, after the module's is copied away: they share target/release/doze-broker.
    await b.run(["cargo", "build", "--locked", "--release", "-p", "doze-broker", "--no-default-features"], version);
    copyFileSync(built, join(b.out, STANDALONE));
    for (const f of [MODULE, STANDALONE]) b.sign(join(b.out, f), IDENTIFIERS[f]);
    await b.check(SAYS, () => {
      for (const f of [MODULE, STANDALONE]) {
        const said = b.read([join(b.out, f), "--version"]);
        if (said !== `doze-broker ${b.version}`) throw new Error(`${f} --version says '${said}', not 'doze-broker ${b.version}'`);
      }
    });
    await b.check(SMOKE, () => smoke(b, join(b.out, STANDALONE)));
  },
};

/** On a port nobody has (the workflow's own 39092 could be somebody's here) and a data folder of the build's. */
async function smoke(b: Build, program: string): Promise<void> {
  const free = Bun.listen({ hostname: "127.0.0.1", port: 0, socket: { data() {} } });
  const port = free.port;
  free.stop(true);
  const p = Bun.spawn([program, "--listen", `127.0.0.1:${port}`, "--data-dir", mkdtempSync(join(b.work, "data."))], { env: b.env, stdin: "ignore", stdout: "pipe", stderr: "pipe" });
  const log = Promise.all([new Response(p.stdout).text(), new Response(p.stderr).text()]).then((l) => l.join(""));
  let up = false;
  for (let i = 0; i < 100 && !up && p.exitCode === null; i++) {
    up = await Bun.connect({ hostname: "127.0.0.1", port, socket: { data() {} } }).then(
      (s) => (s.end(), true),
      () => false,
    );
    if (!up) await Bun.sleep(100);
  }
  if (up) await Bun.sleep(1000);
  p.kill();
  await p.exited;
  const said = await log;
  console.log(said);
  if (!up) throw new Error("the standalone broker did not start");
  if (/console is listening|schema registry is listening/.test(said)) throw new Error("the standalone build serves the console or the schema registry");
}
