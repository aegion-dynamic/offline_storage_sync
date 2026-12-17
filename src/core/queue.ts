import type { IStorageDriver } from '../drivers/IStorageDriver';
import type { QueueItem } from '../types';
import { withLock } from './lock';

export const QUEUE_KEY = 'asyncstorage::__queue__';
export const MAX_RETRIES = 5;

export class Queue {
  private items: QueueItem[] = [];
  private loaded = false;

  constructor(private readonly driver: IStorageDriver) {}

  async load(): Promise<void> {
    const raw = await this.driver.get(QUEUE_KEY);
    if (raw) {
      try {
        // Synced items are history only; drop them so the queue cannot grow forever.
        this.items = (JSON.parse(raw) as QueueItem[]).filter((item) => !item.synced);
      } catch (error) {
        // Keep the unreadable data instead of overwriting it with an empty queue.
        console.warn('[async-storage-sync] Queue data is corrupted; backed up to', `${QUEUE_KEY}.corrupt`, error);
        await this.driver.set(`${QUEUE_KEY}.corrupt`, raw);
        this.items = [];
      }
    }
    this.loaded = true;
  }

  async enqueue(item: QueueItem): Promise<void> {
    this.assertLoaded();
    this.items.push(item);
    await this.persist();
  }

  getPending(): QueueItem[] {
    this.assertLoaded();
    return this.items.filter((item) => !item.synced && item.retries < MAX_RETRIES);
  }

  getPendingForCollection(collectionName: string): QueueItem[] {
    return this.getPending().filter((item) => item.key === collectionName);
  }

  getPendingForRecord(collectionName: string, recordId: string): QueueItem | undefined {
    return this.getPending().find((item) => item.key === collectionName && item.recordId === recordId);
  }

  getAll(): QueueItem[] {
    this.assertLoaded();
    return [...this.items];
  }

  async markSynced(itemId: string): Promise<void> {
    this.assertLoaded();
    const item = this.items.find((entry) => entry.id === itemId);
    if (item) {
      item.synced = true;
      item.retries = 0;
    }
    await this.persist();
  }

  async incrementRetry(itemId: string): Promise<void> {
    this.assertLoaded();
    const item = this.items.find((entry) => entry.id === itemId);
    if (item) {
      item.retries += 1;
      item.lastAttemptTs = Date.now();
    }
    await this.persist();
  }

  async remove(itemId: string): Promise<void> {
    this.assertLoaded();
    this.items = this.items.filter((entry) => entry.id !== itemId);
    await this.persist();
  }

  /** Remove queue items of one record, e.g. when the record is deleted or replaced. */
  async removeForRecord(collectionName: string, recordId: string, onlyUnsynced = false): Promise<void> {
    this.assertLoaded();
    this.items = this.items.filter(
      (entry) =>
        !(entry.key === collectionName && entry.recordId === recordId && (!onlyUnsynced || !entry.synced))
    );
    await this.persist();
  }

  async clear(): Promise<void> {
    this.items = [];
    await this.persist();
  }

  private persist(): Promise<void> {
    // Serialized: the snapshot is taken inside the lock, so writes land in order.
    return withLock(QUEUE_KEY, () => this.driver.set(QUEUE_KEY, JSON.stringify(this.items)));
  }

  private assertLoaded(): void {
    if (!this.loaded) {
      throw new Error(
        '[Queue] Queue has not been loaded yet. Ensure AsyncStorageSync.init() has completed before use.'
      );
    }
  }
}
