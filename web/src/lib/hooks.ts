// React hooks the pages share: an overlay with its own address, a stable callback, a window-width query.
import { useCallback, useLayoutEffect, useRef, useSyncExternalStore } from "react";
import { hintOpener } from "@/lib/opener";

/** An overlay with its own address: opened from the page it pushes a history entry, so closing goes Back; opened by a deep
 * link there is nothing of ours to go back to, so closing replaces the address. */
type Patch = Record<string, string | number | undefined>;

export function useRoutedOverlay(set: (patch: Patch, replace: boolean) => void) {
  const pushed = useRef(false);
  return {
    /** Opens the overlay. The focus comes back to what opened it by the shared mechanism of every Dialog and Sheet
     * (lib/opener.ts); `from`, when given, is that opener. */
    open(patch: Patch, from?: HTMLElement | null) {
      hintOpener(from);
      pushed.current = true;
      set(patch, false);
    },
    close(patch: Patch) {
      if (pushed.current) {
        pushed.current = false;
        window.history.back();
      } else set(patch, true);
    },
    /** Moves inside the overlay (another config, another tab) without a new history entry. */
    move(patch: Patch) {
      set(patch, true);
    },
  };
}

/** A callback whose identity never changes but which always calls the latest `fn`: a table's columns that hold it are made
 * once, so a refresh does not draw the rows' buttons again (which would lose the focus). */
// eslint-disable-next-line @typescript-eslint/no-explicit-any
export function useStable<A extends any[], R>(fn: (...a: A) => R): (...a: A) => R {
  const ref = useRef(fn);
  useLayoutEffect(() => {
    ref.current = fn;
  });
  return useCallback((...a: A) => ref.current(...a), []);
}

/** Whether the window is at least `px` wide (a media query, followed as it changes). */
export function useMinWidth(px: number): boolean {
  const q = `(min-width: ${px}px)`;
  return useSyncExternalStore(
    (on) => {
      const m = window.matchMedia(q);
      m.addEventListener("change", on);
      return () => m.removeEventListener("change", on);
    },
    () => window.matchMedia(q).matches,
    () => true,
  );
}
