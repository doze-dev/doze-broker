import { expect, test } from "bun:test";
import { CLOSED_TO_NETWORK, closedNow, isClosed, refusalOf } from "./closed";

test("only the door's refusal closes the app", () => {
  expect(isClosed({ code: CLOSED_TO_NETWORK, message: "This broker now has ACLs" })).toBe(true);
  expect(isClosed({ code: "FORBIDDEN", message: "x" })).toBe(false);
  expect(isClosed({ code: CLOSED_TO_NETWORK })).toBe(false);
  expect(isClosed(null)).toBe(false);
  expect(isClosed("CONSOLE_CLOSED_TO_NETWORK")).toBe(false);
});

test("a refused stream says the server's words, and the door's refusal closes the app", async () => {
  const answer = (status: number, body: unknown) => ({ status, json: () => Promise.resolve(body) });
  expect(await refusalOf(answer(503, { code: "BUSY", message: "Too many streams." }))).toBe("Too many streams.");
  expect(closedNow()).toBeNull();
  expect(await refusalOf({ status: 502, json: () => Promise.reject(new Error("not JSON")) })).toBe("The console answered 502.");
  expect(await refusalOf(answer(403, { code: CLOSED_TO_NETWORK, message: "This broker now has ACLs." }))).toBe("This broker now has ACLs.");
  expect(closedNow()).toBe("This broker now has ACLs.");
});
