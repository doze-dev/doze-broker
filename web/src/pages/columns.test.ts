// What a table's columns leave for the words people came to read, at the widths of the windows they use.
import { expect, test } from "bun:test";
import type { ColumnDef } from "@tanstack/react-table";
import { headerWidth } from "@/components/app/data-table";
import { columns as messages } from "./topics/messages";
import { columns as subjects } from "./schemas/list";
import { utcDay } from "./schemas/parts";

/** A letter of the tables' monospace face (12.5 px), and a cell's padding. */
const LETTER = 7.55;
const PADDING = 24;
/** The window less the sidebar and the page's margins. */
const room = (window: number) => window - 256 - 48;

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Columns = (ColumnDef<any> & { size?: number; min?: number })[];

/** What the column without a size gets, as the table lays it out. */
function left(cols: Columns, window: number): number {
  const fixed = cols.filter((c) => c.size).reduce((a, c) => a + Math.max(c.size!, headerWidth(c.header, true)), 0);
  return Math.max(room(window) - fixed, cols.find((c) => !c.size)?.min ?? 0);
}

test("a record's value is not cut before 40 letters in any window", () => {
  for (const window of [1024, 1280, 1440, 1600, 1920]) {
    const cols = messages(() => {}, window >= 1280, window >= 1600) as Columns;
    expect((left(cols, window) - PADDING) / LETTER).toBeGreaterThanOrEqual(40);
  }
});

test("a schema's Registered date fits its column", () => {
  const c = (subjects(true) as Columns).find((c) => c.id === "registered")!;
  expect(utcDay("2026-12-26T10:33:05Z").length * LETTER + PADDING).toBeLessThanOrEqual(c.size!);
});
