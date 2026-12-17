import type { Queue } from './queue';
import { MAX_RETRIES, QUEUE_KEY } from './queue';
import { STORAGE_PREFIX, updateCollection } from './collections';
import { log } from './log';
import type { IStorageDriver } from '../drivers/IStorageDriver';
import type {
  ResolvedConfig,
  QueueItem,
  StoredRecord,
  SyncedCallback,
  AuthErrorCallback,
  OnSyncSuccess,
  FlushItemResult,
  FlushResult,
} from '../types';

declare const require: (id: string) => any;

const DEBOUNCE_MS = 500;
const BACKOFF_BASE_MS = 1000;
const DEFAULT_TTL_MS = 7 * 24 * 60 * 60 * 1000;

// Client errors that are worth another attempt; every other 4xx is permanent.
const RETRYABLE_CLIENT_ERRORS = new Set([408, 425, 429]);

function buildAuthHeaders(credentials: Record<string, string>): Record<string, string> {
  const headers: Record<string, string> = { ...credentials };
  const apiKey = headers.apiKey;

  if (apiKey && !headers.Authorization && !headers.authorization) {
    headers.Authorization = `Bearer ${apiKey}`;
  }

  delete headers.apiKey;
  return headers;
}

type Result<T extends Record<string, unknown>> = FlushResult<T>;

export class SyncEngine {
  private isFlushing = false;
  private unsubscribeNetInfo?: () => void;
  private debounceTimer?: ReturnType<typeof setTimeout>;

  private onSyncedCb?: SyncedCallback;
  private onAuthErrorCb?: AuthErrorCallback;
  private onStorageFullCb?: () => void;

  constructor(
    private readonly config: ResolvedConfig,
    private readonly queue: Queue,
    private readonly driver: IStorageDriver
  ) {}

  onSynced(cb: SyncedCallback): void {
    this.onSyncedCb = cb;
  }

  onAuthError(cb: AuthErrorCallback): void {
    this.onAuthErrorCb = cb;
  }

  onStorageFull(cb: () => void): void {
    this.onStorageFullCb = cb;
  }

  emitStorageFull(): void {
    this.onStorageFullCb?.();
  }

  start(): void {
    try {
      const NetInfo = require('@react-native-community/netinfo').default;

      this.unsubscribeNetInfo = NetInfo.addEventListener((state: { isConnected: boolean | null }) => {
        log('[SyncEngine] NetInfo change → isConnected:', state.isConnected);
        if (state.isConnected) {
          this.scheduleFlush();
        }
      });

      NetInfo.fetch().then((state: { isConnected: boolean | null }) => {
        if (state.isConnected) {
          this.scheduleFlush();
        }
      });
    } catch (e) {
      console.warn(
        '[async-storage-sync] @react-native-community/netinfo not available — auto-sync disabled. Install it to enable auto-sync.',
        e
      );
    }
  }

  stop(): void {
    if (this.unsubscribeNetInfo) {
      this.unsubscribeNetInfo();
      this.unsubscribeNetInfo = undefined;
    }
    if (this.debounceTimer) {
      clearTimeout(this.debounceTimer);
      this.debounceTimer = undefined;
    }
  }

  triggerFlushSoon(): void {
    this.scheduleFlush();
  }

  private scheduleFlush(): void {
    if (this.debounceTimer) {
      clearTimeout(this.debounceTimer);
    }
    this.debounceTimer = setTimeout(() => {
      void this.flushAutoSyncTargetWithResult();
    }, DEBOUNCE_MS);
  }

  private async flushAutoSyncTargetWithResult(): Promise<FlushResult> {
    const configuredCollections = this.config.autoSyncCollections
      ?.map((name) => name.trim())
      .filter((name) => name.length > 0);

    if (!configuredCollections || configuredCollections.length === 0) {
      return this.flushWithResult();
    }

    return this.flushCollectionsWithResult(configuredCollections);
  }

  private createEmptyResult<T extends Record<string, unknown> = Record<string, unknown>>(): Result<T> {
    return {
      attempted: 0,
      synced: 0,
      failed: 0,
      retried: 0,
      deferred: 0,
      networkErrors: 0,
      remainingPending: 0,
      skippedAlreadyFlushing: false,
      items: [],
    };
  }

  private mergeResult<T extends Record<string, unknown>>(target: Result<T>, source: Result<T>): void {
    target.attempted += source.attempted;
    target.synced += source.synced;
    target.failed += source.failed;
    target.retried += source.retried;
    target.deferred += source.deferred;
    target.networkErrors += source.networkErrors;
    target.items.push(...source.items);
    target.remainingPending = source.remainingPending;
    target.skippedAlreadyFlushing = target.skippedAlreadyFlushing || source.skippedAlreadyFlushing;
  }

  /**
   * Single-flight wrapper: only one flush runs at a time. A call made while another
   * is running returns an empty result with `skippedAlreadyFlushing: true`.
   */
  private async exclusive<T extends Record<string, unknown>>(
    getPending: () => QueueItem[],
    run: (result: Result<T>) => Promise<void>
  ): Promise<Result<T>> {
    const result = this.createEmptyResult<T>();
    if (this.isFlushing) {
      log('[SyncEngine] flush skipped — already flushing');
      result.skippedAlreadyFlushing = true;
      result.remainingPending = getPending().length;
      return result;
    }
    this.isFlushing = true;
    try {
      await run(result);
      result.remainingPending = getPending().length;
      return result;
    } finally {
      this.isFlushing = false;
    }
  }

  private async syncAll<T extends Record<string, unknown>>(items: QueueItem[], result: Result<T>): Promise<void> {
    for (const item of items) {
      result.attempted += 1;
      const itemResult = await this.syncItem<T>(item);
      result.items.push(itemResult);
      switch (itemResult.status) {
        case 'synced':
          result.synced += 1;
          break;
        case 'failed':
        case 'auth-error':
          result.failed += 1;
          break;
        case 'retried':
          result.retried += 1;
          break;
        case 'deferred-backoff':
          result.deferred += 1;
          break;
        case 'network-error':
          result.networkErrors += 1;
          break;
      }
      // The credentials are rejected for every item; do not hammer the server with the rest.
      if (itemResult.status === 'auth-error') break;
    }
  }

  async flushCollectionsWithResult<T extends Record<string, unknown> = Record<string, unknown>>(
    collectionNames: string[]
  ): Promise<FlushResult<T>> {
    const result = this.createEmptyResult<T>();

    for (const collectionName of collectionNames) {
      this.mergeResult(result, await this.flushCollectionWithResult<T>(collectionName));
    }

    result.remainingPending = this.queue.getPending().length;
    return result;
  }

  flushWithResult<T extends Record<string, unknown> = Record<string, unknown>>(): Promise<FlushResult<T>> {
    return this.exclusive<T>(
      () => this.queue.getPending(),
      (result) => this.syncAll(this.queue.getPending(), result)
    );
  }

  flushCollectionWithResult<T extends Record<string, unknown> = Record<string, unknown>>(
    collectionName: string
  ): Promise<FlushResult<T>> {
    return this.exclusive<T>(
      () => this.queue.getPendingForCollection(collectionName),
      (result) => this.syncAll(this.queue.getPendingForCollection(collectionName), result)
    );
  }

  async flushRecord(collectionName: string, recordId: string): Promise<void> {
    await this.exclusive(
      () => this.queue.getPending(),
      async (result) => {
        const item = this.queue.getPendingForRecord(collectionName, recordId);
        if (item) await this.syncAll([item], result);
      }
    );
  }

  /** Delete records whose TTL has passed. Survives app restarts, unlike a timer. */
  async sweepExpired(): Promise<void> {
    const now = Date.now();
    const keys = await this.driver.getAllKeys();
    for (const key of keys) {
      if (!key.startsWith(STORAGE_PREFIX) || key === QUEUE_KEY || key.startsWith(`${QUEUE_KEY}.`)) continue;
      await updateCollection(this.driver, key.slice(STORAGE_PREFIX.length), (records) => {
        const kept = records.filter((record) => !(record.meta.expiresAt && record.meta.expiresAt <= now));
        return kept.length === records.length ? undefined : kept;
      });
    }
  }

  private async syncItem<T extends Record<string, unknown> = Record<string, unknown>>(
    item: QueueItem
  ): Promise<FlushItemResult<T>> {
    const base = { itemId: item.id, collection: item.key, recordId: item.recordId };

    if (item.retries > 0) {
      const backoffMs = Math.pow(2, item.retries) * BACKOFF_BASE_MS;
      const elapsed = Date.now() - (item.lastAttemptTs ?? item.ts);
      if (elapsed < backoffMs) {
        log(`[SyncEngine] backoff — retries: ${item.retries}, ${backoffMs - elapsed}ms left`);
        return { ...base, status: 'deferred-backoff' };
      }
    }

    let storedRecord: StoredRecord<T>;
    let body: Record<string, unknown>;
    try {
      storedRecord = JSON.parse(item.payload) as StoredRecord<T>;
      const payload = storedRecord.data as Record<string, unknown>;
      body = this.config.payloadTransformer ? this.config.payloadTransformer(payload) : payload;
    } catch (e) {
      // An unreadable payload can never succeed; drop it instead of retrying forever.
      console.warn('[async-storage-sync] Dropping queue item with an unreadable payload:', item.id, e);
      await this.queue.remove(item.id);
      return { ...base, status: 'failed' };
    }

    let response: Response;
    try {
      const url = `${this.config.serverUrl}${this.config.endpoint}`;
      log(`[SyncEngine] POST ${url} — key: ${item.key}, recordId: ${item.recordId}`);
      response = await fetch(url, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          ...buildAuthHeaders(this.config.credentials),
        },
        body: JSON.stringify(body),
      });
    } catch (e) {
      log('[SyncEngine] Network error (offline?) — will retry on next flush:', e);
      return { ...base, status: 'network-error' };
    }

    const httpStatus = response.status;
    log(`[SyncEngine] Response: ${httpStatus}`);

    if (response.ok) {
      await this.handleSuccess(item);
      return { ...base, status: 'synced', httpStatus, record: storedRecord };
    }

    if (httpStatus === 401 || httpStatus === 403) {
      // Keep the data. The user can sign in again and the item will go out on the next flush.
      this.onAuthErrorCb?.(httpStatus, item);
      return { ...base, status: 'auth-error', httpStatus, record: storedRecord };
    }

    if (httpStatus >= 500 || RETRYABLE_CLIENT_ERRORS.has(httpStatus)) {
      await this.handleRetryableError(item);
      return { ...base, status: 'retried', httpStatus, record: storedRecord };
    }

    await this.handlePermanentError(item);
    return { ...base, status: 'failed', httpStatus, record: storedRecord };
  }

  private async handleSuccess(item: QueueItem): Promise<void> {
    await this.queue.markSynced(item.id);

    const strategy: OnSyncSuccess = this.config.onSyncSuccess ?? 'keep';

    if (strategy === 'delete') {
      await this.removeRecord(item.key, item.recordId);
    } else if (strategy === 'ttl') {
      const expiresAt = Date.now() + (this.config.ttl ?? DEFAULT_TTL_MS);
      await this.updateRecord(item.key, item.recordId, (meta) => {
        meta.synced = 'synced';
        meta.expiresAt = expiresAt;
      });
    } else {
      await this.updateRecord(item.key, item.recordId, (meta) => {
        meta.synced = 'synced';
      });
    }

    this.onSyncedCb?.(item);
  }

  private async handleRetryableError(item: QueueItem): Promise<void> {
    await this.queue.incrementRetry(item.id);
    if (item.retries >= MAX_RETRIES) {
      // Out of attempts: surface it on the record. requeueFailed() gives it a fresh start on next launch.
      await this.handlePermanentError(item);
    }
  }

  private async handlePermanentError(item: QueueItem): Promise<void> {
    await this.queue.remove(item.id);
    await this.updateRecord(item.key, item.recordId, (meta) => {
      meta.synced = 'failed';
    });
  }

  private updateRecord(
    collectionName: string,
    recordId: string,
    change: (meta: StoredRecord['meta']) => void
  ): Promise<void> {
    return updateCollection(this.driver, collectionName, (records) => {
      const record = records.find((entry) => entry.meta.id === recordId);
      if (!record) return undefined;
      change(record.meta);
      return records;
    });
  }

  private removeRecord(collectionName: string, recordId: string): Promise<void> {
    return updateCollection(this.driver, collectionName, (records) =>
      records.filter((record) => record.meta.id !== recordId)
    );
  }
}
