let enabled = false;

export function setDebug(value: boolean): void {
  enabled = value;
}

/** Debug logging, silent unless `debug: true` is passed to init. Warnings use console.warn directly. */
export function log(...args: unknown[]): void {
  if (enabled) console.log(...args);
}
