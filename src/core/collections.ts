import type { IStorageDriver } from '../drivers/IStorageDriver';
import type { StoredRecord } from '../types';
import { withLock } from './lock';

export const STORAGE_PREFIX = 'asyncstorage::';

export function collectionKey(name: string): string {
  return `${STORAGE_PREFIX}${name}`;
}

export async function readCollection<T = Record<string, unknown>>(
  driver: IStorageDriver,
  name: string
): Promise<StoredRecord<T>[]> {
  const raw = await driver.get(collectionKey(name));
  return raw ? (JSON.parse(raw) as StoredRecord<T>[]) : [];
}

/**
 * Atomic read-modify-write of one collection. `change` receives the current
 * records and returns the records to store, or undefined to leave them as is.
 */
export function updateCollection(
  driver: IStorageDriver,
  name: string,
  change: (records: StoredRecord[]) => StoredRecord[] | undefined
): Promise<void> {
  const key = collectionKey(name);
  return withLock(key, async () => {
    const next = change(await readCollection(driver, name));
    if (next) await driver.set(key, JSON.stringify(next));
  });
}
