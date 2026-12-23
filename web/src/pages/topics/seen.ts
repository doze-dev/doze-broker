// The ids the Messages tail remembers having shown or held, so that a reconnect's replay adds none twice.

/** The most ids remembered: a reconnect replays little, so the newest few thousand are enough, and a tail left open for
 * a day does not keep an id for every record it ever saw. Four times what the tail shows and holds (200 and 500). */
export const SEEN_MOST = 2800;

/** Whether `id` is new to `seen`; if so it is remembered, and the oldest ids beyond `most` are forgotten. */
export function remember(seen: Set<string>, id: string, most: number): boolean {
  if (seen.has(id)) return false;
  seen.add(id);
  for (const old of seen) {
    if (seen.size <= most) break;
    seen.delete(old);
  }
  return true;
}
