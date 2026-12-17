const tails = new Map<string, Promise<void>>();

/**
 * Runs `fn` after every earlier call with the same key has finished.
 * Serializes read-modify-write cycles on one storage key so concurrent
 * callers cannot overwrite each other's changes.
 */
export function withLock<T>(key: string, fn: () => Promise<T>): Promise<T> {
  const previous = tails.get(key) ?? Promise.resolve();
  const run = previous.then(fn);
  const tail = run.then(
    () => undefined,
    () => undefined
  );
  tails.set(key, tail);
  void tail.then(() => {
    if (tails.get(key) === tail) tails.delete(key);
  });
  return run;
}
