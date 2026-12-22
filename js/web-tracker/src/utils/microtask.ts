/** Runs `fn` when the current code has finished, before the browser handles anything else. */
export function scheduleMicrotask(fn: () => void) {
  if (typeof queueMicrotask === "function") {
    queueMicrotask(fn);
    return;
  }
  // Fallback (older environments)
  Promise.resolve().then(fn);
}
