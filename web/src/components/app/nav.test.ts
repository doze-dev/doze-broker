import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { PAGES } from "./nav";

test("the console people run has no page of its developers: not in the palette, and not in the build", () => {
  expect(PAGES.map((p) => p.to)).not.toContain("/gallery");
  const manifest = readFileSync(join(import.meta.dir, "../../../../crates/kafka-console/web-dist/manifest.rs"), "utf8");
  expect(manifest).toContain("assets/live-");
  expect(manifest).not.toContain("assets/gallery-");
});
