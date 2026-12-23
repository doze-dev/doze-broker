import { expect, test } from "bun:test";
import { isOfGroup } from "./group-keys";

test("a deleted group's own answers are not asked again: its pages and its requests on Live", () => {
  expect(isOfGroup(["group", "billing", "lag", false], "billing")).toBe(true);
  expect(isOfGroup(["live-group-wire", "billing", "q=1"], "billing")).toBe(true);
  expect(isOfGroup(["groups", "billing"], "billing")).toBe(false);
  expect(isOfGroup(["group", "billing-eu"], "billing")).toBe(false);
  expect(isOfGroup(["topics", "one", "billing"], "billing")).toBe(false);
});
