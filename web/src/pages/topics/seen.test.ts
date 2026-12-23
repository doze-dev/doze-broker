import { expect, test } from "bun:test";
import { remember } from "./seen";

test("an id is new once, and the tail forgets the oldest ids beyond its limit", () => {
  const seen = new Set<string>();
  expect(remember(seen, "0-1", 3)).toBe(true);
  expect(remember(seen, "0-1", 3)).toBe(false);
  for (const id of ["0-2", "0-3", "0-4", "0-5"]) expect(remember(seen, id, 3)).toBe(true);
  expect([...seen]).toEqual(["0-3", "0-4", "0-5"]);
  // A tail left open for a day holds no more than its limit.
  for (let i = 0; i < 10_000; i++) remember(seen, `1-${i}`, 3);
  expect(seen.size).toBe(3);
  // An id from the newest replay is still known; one long gone would be new again.
  expect(remember(seen, "1-9999", 3)).toBe(false);
  expect(remember(seen, "0-1", 3)).toBe(true);
});
