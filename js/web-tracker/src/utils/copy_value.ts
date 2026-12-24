function isPlainObject(v: object) {
  const proto = Object.getPrototypeOf(v);
  // Object.prototype of any window, or none.
  return proto === null || Object.getPrototypeOf(proto) === null;
}

/**
 * Copies arrays and plain objects at every level, so later changes to them don't reach the copy.
 * Other values, such as functions and DOM elements, are kept as they are.
 */
export function copyValue<T>(value: T, copies = new Map<unknown, unknown>()): T {
  if (!value || typeof value !== "object") return value;
  const isArray = Array.isArray(value);
  if (!isArray && !isPlainObject(value)) return value;
  if (copies.has(value)) return copies.get(value) as T;
  const copy: Record<string, unknown> | unknown[] = isArray ? [] : {};
  copies.set(value, copy);
  for (const key of Object.keys(value)) {
    (copy as Record<string, unknown>)[key] = copyValue(
      (value as Record<string, unknown>)[key],
      copies,
    );
  }
  return copy as T;
}
