import { expect, test } from "bun:test";
import { isOfTopic } from "./topic-writes";

test("deleting a topic drops the topic's answers, and not a group's or a search's of the same name", () => {
  expect(isOfTopic(["topics", "one", "orders", "frame"], "orders")).toBe(true);
  expect(isOfTopic(["form", "delete", "orders", ""], "orders")).toBe(true);
  expect(isOfTopic(["topic-config", "orders"], "orders")).toBe(true);
  expect(isOfTopic(["live-topic-wire", "orders"], "orders")).toBe(true);
  expect(isOfTopic(["group", "orders"], "orders")).toBe(false);
  expect(isOfTopic(["topics", "list", "orders", false], "orders")).toBe(false);
  expect(isOfTopic(["groups", "orders"], "orders")).toBe(false);
  expect(isOfTopic(["topics", "one", "orders-eu"], "orders")).toBe(false);
});
