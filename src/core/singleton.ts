import type { IStorageDriver } from '../drivers/IStorageDriver';
import { AsyncStorageDriver } from '../drivers/AsyncStorageDriver';
import type {
  InitConfig,
  ResolvedConfig,
  SaveOptions,
  StoredRecord,
  SyncStore,
  QueueItem,
  FlushResult,
  SyncedCallback,
  AuthErrorCallback,
  StorageFullCallback,
  DuplicateStrategy,
} from '../types';
import { Queue, QUEUE_KEY } from './queue';
import { SyncEngine } from './sync-engine';
import { STORAGE_PREFIX, collectionKey, readCollection, updateCollection } from './collections';
import { log, setDebug } from './log';

function generateId(): string {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (char) => {
    const random = (Math.random() * 16) | 0;
    const value = char === 'x' ? random : (random & 0x3) | 0x8;
    return value.toString(16);
  });
}

const DEFAULTS = {
  autoSync: true,
  syncOnSave: false,
  endpoint: '/sync',
  onSyncSuccess: 'keep' as const,
  ttl: 7 * 24 * 60 * 60 * 1000,
  duplicateStrategy: 'append' as const,
  debug: false,
};

function resolveRecordId(
  data: Record<string, unknown>,
  resolver?: (item: Record<string, unknown>) => string
): string {
  if (!resolver) return generateId();
  const resolved = resolver(data);
  return resolved && resolved.trim().length > 0 ? resolved : generateId();
}

export class AsyncStorageSync {
  private static instance: AsyncStorageSync | null = null;

  private readonly queue: Queue;
  private readonly engine: SyncEngine;

  private constructor(
    private readonly config: ResolvedConfig,
    private readonly driver: IStorageDriver
  ) {
    this.queue = new Queue(driver);
    this.engine = new SyncEngine(config, this.queue, driver);
  }

  static async init(config: InitConfig): Promise<AsyncStorageSync> {
    if (AsyncStorageSync.instance) {
      return AsyncStorageSync.instance;
    }

    let driver: IStorageDriver;
    if (config.driver === 'asyncstorage') {
      driver = new AsyncStorageDriver();
    } else {
      throw new Error(
        `[async-storage-sync] Unknown driver: "${config.driver}". Only "asyncstorage" is available in v1.`
      );
    }

    const fullConfig: ResolvedConfig = {
      autoSync: DEFAULTS.autoSync,
      syncOnSave: DEFAULTS.syncOnSave,
      endpoint: DEFAULTS.endpoint,
      onSyncSuccess: DEFAULTS.onSyncSuccess,
      ttl: DEFAULTS.ttl,
      duplicateStrategy: DEFAULTS.duplicateStrategy,
      debug: DEFAULTS.debug,
      ...config,
    };
    setDebug(fullConfig.debug);

    const instance = new AsyncStorageSync(fullConfig, driver);
    await instance.queue.load();
    await instance.engine.sweepExpired();
    await instance.requeueFailed();
    if (fullConfig.autoSync) {
      log('[AsyncStorageSync] autoSync enabled — starting sync engine');
      instance.engine.start();
    } else {
      log('[AsyncStorageSync] autoSync disabled — call flushWithResult() or syncWithResult(collection) manually');
    }

    AsyncStorageSync.instance = instance;
    return instance;
  }

  static isInitialized(): boolean {
    return AsyncStorageSync.instance !== null;
  }

  static async ensureInitialized(config?: InitConfig): Promise<AsyncStorageSync> {
    if (AsyncStorageSync.instance) {
      return AsyncStorageSync.instance;
    }

    if (!config) {
      throw new Error(
        '[async-storage-sync] Queue is not initialized. Call initSyncQueue(config) during app bootstrap, or call ensureInitialized(config) before using getSyncQueue().'
      );
    }

    return AsyncStorageSync.init(config);
  }

  static getInstance(): AsyncStorageSync {
    if (!AsyncStorageSync.instance) {
      throw new Error(
        '[async-storage-sync] getInstance() called before initialization. Recovery: await initSyncQueue(config) at startup, or await ensureInitialized(config) before accessing the queue.'
      );
    }
    return AsyncStorageSync.instance;
  }

  async save<T extends Record<string, unknown>>(
    name: string,
    data: T,
    options: SaveOptions = {}
  ): Promise<StoredRecord<T>> {
    const strategy: DuplicateStrategy =
      options.duplicateStrategy ?? this.config.duplicateStrategy ?? DEFAULTS.duplicateStrategy;

    const type = options.type ?? name;

    let record!: StoredRecord<T>;
    let replaced = false;

    try {
      await updateCollection(this.driver, name, (records) => {
        if (strategy === 'overwrite') {
          const existingIndex = records.findIndex((entry) => entry.meta.type === type);
          if (existingIndex !== -1) {
            const existing = records[existingIndex];
            record = {
              meta: { ...existing.meta, ts: Date.now(), synced: 'pending', type, expiresAt: undefined },
              data,
            };
            records[existingIndex] = record as StoredRecord;
            replaced = true;
            return records;
          }
        }

        record = {
          meta: {
            id: resolveRecordId(data, this.config.idResolver),
            ts: Date.now(),
            synced: 'pending',
            type,
            retries: 0,
          },
          data,
        };
        records.push(record as StoredRecord);
        return records;
      });
    } catch (error) {
      if (String(error).includes('STORAGE_FULL')) {
        this.engine.emitStorageFull();
        throw new Error('[async-storage-sync] Storage is full.');
      }
      throw error;
    }

    // The old version of a replaced record must not be sent as well.
    if (replaced) await this.queue.removeForRecord(name, record.meta.id, true);
    await this.enqueueRecord(name, record, options);
    if (this.config.syncOnSave) {
      this.engine.triggerFlushSoon();
    }
    return record;
  }

  private async enqueueRecord<T extends Record<string, unknown>>(
    name: string,
    record: StoredRecord<T>,
    _options: SaveOptions
  ): Promise<void> {
    const queueItem: QueueItem = {
      id: generateId(),
      key: name,
      recordId: record.meta.id,
      payload: JSON.stringify(record),
      endpoint: this.config.endpoint,
      ts: Date.now(),
      retries: 0,
      synced: false,
    };

    await this.queue.enqueue(queueItem);
  }

  async getAll<T extends Record<string, unknown>>(name: string): Promise<StoredRecord<T>[]> {
    return this.getCollection<T>(name);
  }

  async getById<T extends Record<string, unknown>>(
    name: string,
    id: string
  ): Promise<StoredRecord<T> | null> {
    const records = await this.getCollection<T>(name);
    return records.find((record) => record.meta.id === id) ?? null;
  }

  async deleteById(name: string, id: string): Promise<void> {
    await updateCollection(this.driver, name, (records) => records.filter((record) => record.meta.id !== id));
    await this.queue.removeForRecord(name, id);
  }

  async deleteCollection(name: string): Promise<void> {
    await this.driver.remove(collectionKey(name));
    for (const item of this.queue.getAll().filter((entry) => entry.key === name)) {
      await this.queue.remove(item.id);
    }
  }

  async syncWithResult<T extends Record<string, unknown> = Record<string, unknown>>(
    name: string
  ): Promise<FlushResult<T>> {
    return this.engine.flushCollectionWithResult(name);
  }

  async syncManyWithResult<T extends Record<string, unknown> = Record<string, unknown>>(
    names: string[]
  ): Promise<FlushResult<T>> {
    return this.engine.flushCollectionsWithResult(names);
  }

  async syncById(name: string, id: string): Promise<void> {
    await this.engine.flushRecord(name, id);
  }

  async flushWithResult<T extends Record<string, unknown> = Record<string, unknown>>(): Promise<
    FlushResult<T>
  > {
    return this.engine.flushWithResult();
  }

  asType<T extends Record<string, unknown>>(): SyncStore<T> {
    return {
      save: (collection, item, options) => this.save<T>(collection, item, options),
      getAll: (collection) => this.getAll<T>(collection),
      getById: (collection, id) => this.getById<T>(collection, id),
      flushWithResult: () => this.flushWithResult<T>(),
    };
  }

  /**
   * Re-enqueue any records marked as 'failed' so they are retried on next flush.
   * Called automatically on init to recover from previous 4xx/500 failures.
   */
  async requeueFailed(): Promise<void> {
    const allKeys = await this.driver.getAllKeys();
    const collectionKeys = allKeys.filter(
      (key) => key.startsWith(STORAGE_PREFIX) && key !== QUEUE_KEY && !key.startsWith(`${QUEUE_KEY}.`)
    );

    let total = 0;
    for (const storageKey of collectionKeys) {
      const collectionName = storageKey.slice(STORAGE_PREFIX.length);
      const toEnqueue: QueueItem[] = [];

      await updateCollection(this.driver, collectionName, (records) => {
        if (!Array.isArray(records)) return undefined;
        const failed = records.filter((record) => record?.meta?.synced === 'failed');
        for (const record of failed) {
          toEnqueue.push({
            id: generateId(),
            key: collectionName,
            recordId: record.meta.id,
            payload: JSON.stringify({ ...record, meta: { ...record.meta, synced: 'pending' } }),
            endpoint: this.config.endpoint,
            ts: Date.now(),
            retries: 0,
            synced: false,
          });
          record.meta.synced = 'pending';
        }
        return failed.length > 0 ? records : undefined;
      });

      for (const item of toEnqueue) await this.queue.enqueue(item);
      total += toEnqueue.length;
    }

    if (total > 0) {
      log(`[AsyncStorageSync] Re-enqueued ${total} previously failed record(s) for retry`);
    }
  }

  onSynced(cb: SyncedCallback): void {
    this.engine.onSynced(cb);
  }

  onAuthError(cb: AuthErrorCallback): void {
    this.engine.onAuthError(cb);
  }

  onStorageFull(cb: StorageFullCallback): void {
    this.engine.onStorageFull(cb);
  }

  getQueue(): QueueItem[] {
    return this.queue.getAll();
  }

  async destroy(): Promise<void> {
    this.engine.stop();
    await this.queue.clear();
    // Only this library's keys: the app's own AsyncStorage data must survive.
    for (const key of await this.driver.getAllKeys()) {
      if (key.startsWith(STORAGE_PREFIX)) await this.driver.remove(key);
    }
    AsyncStorageSync.instance = null;
  }

  private getCollection<T extends Record<string, unknown>>(name: string): Promise<StoredRecord<T>[]> {
    return readCollection<T>(this.driver, name);
  }
}
