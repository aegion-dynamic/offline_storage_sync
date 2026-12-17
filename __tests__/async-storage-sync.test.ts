import { beforeEach, describe, expect, it, vi } from 'vitest';
import { AsyncStorageSync, ensureInitialized, isInitialized } from '../src';

type MemStore = Map<string, string>;

const memoryStorage = {
  data: new Map<string, string>() as MemStore,
  getItem: vi.fn(async (key: string) => memoryStorage.data.get(key) ?? null),
  setItem: vi.fn(async (key: string, value: string) => {
    memoryStorage.data.set(key, value);
  }),
  removeItem: vi.fn(async (key: string) => {
    memoryStorage.data.delete(key);
  }),
  getAllKeys: vi.fn(async () => Array.from(memoryStorage.data.keys())),
  clear: vi.fn(async () => {
    memoryStorage.data.clear();
  }),
};

describe('AsyncStorageSync', () => {
  beforeEach(async () => {
    vi.clearAllMocks();
    vi.unstubAllGlobals();
    memoryStorage.data.clear();
    (globalThis as { __ASYNC_STORAGE__?: typeof memoryStorage }).__ASYNC_STORAGE__ = memoryStorage;

    try {
      const instance = AsyncStorageSync.getInstance();
      await instance.destroy();
    } catch {
      // not initialized yet
    }
  });

  it('throws if getInstance() is called before init()', () => {
    expect(() => AsyncStorageSync.getInstance()).toThrow();
  });

  it('exposes initialization state', async () => {
    expect(isInitialized()).toBe(false);

    await AsyncStorageSync.init({
      driver: 'asyncstorage',
      serverUrl: 'https://api.example.com',
      credentials: { apiKey: 'k' },
    });

    expect(isInitialized()).toBe(true);
  });

  it('ensureInitialized throws without config when not initialized', async () => {
    await expect(ensureInitialized()).rejects.toThrow('Queue is not initialized');
  });

  it('ensureInitialized initializes when config is provided', async () => {
    const store = await ensureInitialized({
      driver: 'asyncstorage',
      serverUrl: 'https://api.example.com',
      credentials: { apiKey: 'k' },
    });

    const same = await ensureInitialized();
    expect(store).toBe(same);
  });

  it('syncOnSave triggers debounced best-effort flush after save', async () => {
    vi.useFakeTimers();
    try {
      const fetchMock = vi.fn(async () => ({
        ok: true,
        status: 200,
      }));
      vi.stubGlobal('fetch', fetchMock);

      const store = await AsyncStorageSync.init({
        driver: 'asyncstorage',
        serverUrl: 'https://api.example.com',
        credentials: { apiKey: 'k' },
        autoSync: false,
        syncOnSave: true,
        onSyncSuccess: 'keep',
      });

      await store.save('invoices', { amount: 111 });
      expect(fetchMock).toHaveBeenCalledTimes(0);

      await vi.advanceTimersByTimeAsync(600);
      expect(fetchMock).toHaveBeenCalledTimes(1);
    } finally {
      vi.useRealTimers();
      vi.unstubAllGlobals();
    }
  });

  it('does not flush on save by default', async () => {
    vi.useFakeTimers();
    try {
      const fetchMock = vi.fn(async () => ({
        ok: true,
        status: 200,
      }));
      vi.stubGlobal('fetch', fetchMock);

      const store = await AsyncStorageSync.init({
        driver: 'asyncstorage',
        serverUrl: 'https://api.example.com',
        credentials: { apiKey: 'k' },
        autoSync: false,
        onSyncSuccess: 'keep',
      });

      await store.save('invoices', { amount: 222 });
      await vi.advanceTimersByTimeAsync(600);
      expect(fetchMock).toHaveBeenCalledTimes(0);
    } finally {
      vi.useRealTimers();
      vi.unstubAllGlobals();
    }
  });

  it('returns same singleton instance after init()', async () => {
    const first = await AsyncStorageSync.init({
      driver: 'asyncstorage',
      serverUrl: 'https://api.example.com',
      credentials: { apiKey: 'k' },
    });
    const second = AsyncStorageSync.getInstance();

    expect(first).toBe(second);
  });

  it('saves and reads collection records', async () => {
    const store = await AsyncStorageSync.init({
      driver: 'asyncstorage',
      serverUrl: 'https://api.example.com',
      credentials: { apiKey: 'k' },
    });

    const saved = await store.save('invoices', { amount: 99 });
    const all = await store.getAll<{ amount: number }>('invoices');
    const found = await store.getById<{ amount: number }>('invoices', saved.meta.id);

    expect(all).toHaveLength(1);
    expect(all[0].data.amount).toBe(99);
    expect(found?.meta.id).toBe(saved.meta.id);
    expect(store.getQueue()).toHaveLength(1);
  });

  it('overwrites by _type when duplicateStrategy is overwrite', async () => {
    const store = await AsyncStorageSync.init({
      driver: 'asyncstorage',
      serverUrl: 'https://api.example.com',
      credentials: { apiKey: 'k' },
      duplicateStrategy: 'overwrite',
    });

    await store.save('invoices', { amount: 10 }, { type: 'invoice' });
    await store.save('invoices', { amount: 20 }, { type: 'invoice' });

    const all = await store.getAll<{ amount: number }>('invoices');
    expect(all).toHaveLength(1);
    expect(all[0].data.amount).toBe(20);
  });

  it('flushWithResult marks queue item synced when server returns 200', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => ({
        ok: true,
        status: 200,
      }))
    );

    const store = await AsyncStorageSync.init({
      driver: 'asyncstorage',
      serverUrl: 'https://api.example.com',
      credentials: { apiKey: 'k' },
      onSyncSuccess: 'keep',
    });

    const record = await store.save('invoices', { amount: 11 });
    await store.flushWithResult();

    const refreshed = await store.getById<{ amount: number }>('invoices', record.meta.id);
    expect(refreshed?.meta.synced).toBe('synced');
    expect(store.getQueue()[0]?.synced).toBe(true);

    vi.unstubAllGlobals();
  });

  it('flushWithResult returns sync summary counts', async () => {
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce({
        ok: true,
        status: 200,
      })
      .mockResolvedValueOnce({
        ok: false,
        status: 404,
      })
      .mockResolvedValueOnce({
        ok: false,
        status: 500,
      });

    vi.stubGlobal('fetch', fetchMock);

    const store = await AsyncStorageSync.init({
      driver: 'asyncstorage',
      serverUrl: 'https://api.example.com',
      credentials: { apiKey: 'k' },
      onSyncSuccess: 'keep',
    });

    await store.save('invoices', { amount: 11 });
    await store.save('invoices', { amount: 22 });
    await store.save('invoices', { amount: 33 });

    const result = await store.flushWithResult();

    expect(result.skippedAlreadyFlushing).toBe(false);
    expect(result.attempted).toBe(3);
    expect(result.synced).toBe(1);
    expect(result.failed).toBe(1);
    expect(result.retried).toBe(1);
    expect(result.networkErrors).toBe(0);
    expect(result.deferred).toBe(0);
    expect(result.remainingPending).toBe(1);
    expect(result.items).toHaveLength(3);
    expect(result.items.map((item) => item.status).sort()).toEqual(['failed', 'retried', 'synced']);
  });

  it('removes record after successful sync when onSyncSuccess is delete', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => ({
        ok: true,
        status: 200,
      }))
    );

    const store = await AsyncStorageSync.init({
      driver: 'asyncstorage',
      serverUrl: 'https://api.example.com',
      credentials: { apiKey: 'k' },
      onSyncSuccess: 'delete',
    });

    const record = await store.save('invoices', { amount: 50 });
    await store.flushWithResult();

    const deleted = await store.getById<{ amount: number }>('invoices', record.meta.id);
    expect(deleted).toBeNull();
    expect(store.getQueue()[0]?.synced).toBe(true);
  });

  it('fires onAuthError for 401 and keeps the record queued for retry', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => ({
        ok: false,
        status: 401,
      }))
    );

    const store = await AsyncStorageSync.init({
      driver: 'asyncstorage',
      serverUrl: 'https://api.example.com',
      credentials: { apiKey: 'k' },
    });

    const onAuthError = vi.fn();
    store.onAuthError(onAuthError);

    const record = await store.save('invoices', { amount: 70 });
    await store.flushWithResult();

    const failed = await store.getById<{ amount: number }>('invoices', record.meta.id);
    expect(onAuthError).toHaveBeenCalledTimes(1);
    expect(onAuthError).toHaveBeenCalledWith(401, expect.objectContaining({ recordId: record.meta.id }));
    expect(failed?.meta.synced).toBe('pending');
    expect(store.getQueue()).toHaveLength(1);
  });

  it('syncById only syncs the targeted record', async () => {
    const fetchMock = vi.fn(async () => ({
      ok: true,
      status: 200,
    }));
    vi.stubGlobal('fetch', fetchMock);

    const store = await AsyncStorageSync.init({
      driver: 'asyncstorage',
      serverUrl: 'https://api.example.com',
      credentials: { apiKey: 'k' },
      onSyncSuccess: 'keep',
    });

    const first = await store.save('invoices', { amount: 10 });
    const second = await store.save('invoices', { amount: 20 });

    await store.syncById('invoices', second.meta.id);

    expect(fetchMock).toHaveBeenCalledTimes(1);
    const body = JSON.parse(String(fetchMock.mock.calls[0][1]?.body));
    expect(body.amount).toBe(second.data.amount);

    const firstAfter = await store.getById<{ amount: number }>('invoices', first.meta.id);
    const secondAfter = await store.getById<{ amount: number }>('invoices', second.meta.id);
    expect(firstAfter?.meta.synced).toBe('pending');
    expect(secondAfter?.meta.synced).toBe('synced');
  });

  it('syncWithResult(collection) only sends queued items for that collection', async () => {
    const fetchMock = vi.fn(async () => ({
      ok: true,
      status: 200,
    }));
    vi.stubGlobal('fetch', fetchMock);

    const store = await AsyncStorageSync.init({
      driver: 'asyncstorage',
      serverUrl: 'https://api.example.com',
      credentials: { apiKey: 'k' },
      onSyncSuccess: 'keep',
    });

    const invoice = await store.save('invoices', { amount: 100 });
    const receipt = await store.save('receipts', { amount: 30 });

    const result = await store.syncWithResult('invoices');

    expect(result.attempted).toBe(1);
    expect(result.synced).toBe(1);
    expect(fetchMock).toHaveBeenCalledTimes(1);
    const body = JSON.parse(String(fetchMock.mock.calls[0][1]?.body));
    expect(body.amount).toBe(invoice.data.amount);
    expect(body.amount).toBe(100);

    const invoiceAfter = await store.getById<{ amount: number }>('invoices', invoice.meta.id);
    const receiptAfter = await store.getById<{ amount: number }>('receipts', receipt.meta.id);
    expect(invoiceAfter?.meta.synced).toBe('synced');
    expect(receiptAfter?.meta.synced).toBe('pending');
  });

  it('syncManyWithResult(collections) only sends queued items for selected collections', async () => {
    const fetchMock = vi.fn(async () => ({
      ok: true,
      status: 200,
    }));
    vi.stubGlobal('fetch', fetchMock);

    const store = await AsyncStorageSync.init({
      driver: 'asyncstorage',
      serverUrl: 'https://api.example.com',
      credentials: { apiKey: 'k' },
      onSyncSuccess: 'keep',
    });

    const invoice = await store.save('invoices', { amount: 100 });
    const receipt = await store.save('receipts', { amount: 30 });
    const order = await store.save('orders', { amount: 40 });

    const result = await store.syncManyWithResult(['invoices', 'orders']);

    expect(result.attempted).toBe(2);
    expect(result.synced).toBe(2);
    expect(fetchMock).toHaveBeenCalledTimes(2);
    const sentAmounts = fetchMock.mock.calls.map((call) => JSON.parse(String(call[1]?.body)).amount).sort();
    expect(sentAmounts).toEqual([invoice.data.amount, order.data.amount].sort());

    const invoiceAfter = await store.getById<{ amount: number }>('invoices', invoice.meta.id);
    const receiptAfter = await store.getById<{ amount: number }>('receipts', receipt.meta.id);
    const orderAfter = await store.getById<{ amount: number }>('orders', order.meta.id);
    expect(invoiceAfter?.meta.synced).toBe('synced');
    expect(orderAfter?.meta.synced).toBe('synced');
    expect(receiptAfter?.meta.synced).toBe('pending');
  });

  it('maps apiKey credential to Authorization header for backward compatibility', async () => {
    const fetchMock = vi.fn(async () => ({
      ok: true,
      status: 200,
    }));
    vi.stubGlobal('fetch', fetchMock);

    const store = await AsyncStorageSync.init({
      driver: 'asyncstorage',
      serverUrl: 'https://api.example.com',
      credentials: { apiKey: 'legacy-key' },
      onSyncSuccess: 'keep',
    });

    await store.save('invoices', { amount: 9 });
    await store.flushWithResult();

    const headers = fetchMock.mock.calls[0][1]?.headers as Record<string, string>;
    expect(headers.Authorization).toBe('Bearer legacy-key');
    expect(headers.apiKey).toBeUndefined();
  });

  it('sends custom credential key-value pairs as request headers', async () => {
    const fetchMock = vi.fn(async () => ({
      ok: true,
      status: 200,
    }));
    vi.stubGlobal('fetch', fetchMock);

    const store = await AsyncStorageSync.init({
      driver: 'asyncstorage',
      serverUrl: 'https://api.example.com',
      credentials: {
        'x-api-key': 'custom-key',
        Authorization: 'Token abc123',
      },
      onSyncSuccess: 'keep',
    });

    await store.save('invoices', { amount: 12 });
    await store.flushWithResult();

    const headers = fetchMock.mock.calls[0][1]?.headers as Record<string, string>;
    expect(headers['x-api-key']).toBe('custom-key');
    expect(headers.Authorization).toBe('Token abc123');
  });

  describe('regressions', () => {
    const baseConfig = {
      driver: 'asyncstorage' as const,
      serverUrl: 'https://api.example.com',
      credentials: { apiKey: 'k' },
      autoSync: false,
    };

    const reopen = () => {
      (AsyncStorageSync as unknown as { instance: null }).instance = null;
    };

    it('init succeeds again when the queue already has items', async () => {
      const first = await AsyncStorageSync.init(baseConfig);
      await first.save('invoices', { id: '1' });
      reopen();

      const second = await AsyncStorageSync.init(baseConfig);
      expect(second.getQueue()).toHaveLength(1);
    });

    it('requeues records that failed permanently on a previous launch', async () => {
      vi.stubGlobal('fetch', vi.fn(async () => ({ ok: false, status: 422 })));
      const first = await AsyncStorageSync.init(baseConfig);
      const record = await first.save('invoices', { id: '1' });
      await first.flushWithResult();
      expect((await first.getById('invoices', record.meta.id))?.meta.synced).toBe('failed');
      expect(first.getQueue()).toHaveLength(0);
      reopen();

      const second = await AsyncStorageSync.init(baseConfig);
      expect(second.getQueue()).toHaveLength(1);
      expect((await second.getById('invoices', record.meta.id))?.meta.synced).toBe('pending');
    });

    it('stops the flush after an auth error and keeps every item', async () => {
      const fetchMock = vi.fn(async () => ({ ok: false, status: 401 }));
      vi.stubGlobal('fetch', fetchMock);
      const store = await AsyncStorageSync.init(baseConfig);
      await store.save('invoices', { id: '1' });
      await store.save('invoices', { id: '2' });

      const result = await store.flushWithResult();

      expect(fetchMock).toHaveBeenCalledTimes(1);
      expect(result.items[0].status).toBe('auth-error');
      expect(store.getQueue()).toHaveLength(2);
    });

    it('syncs queued items after the auth problem is fixed', async () => {
      const fetchMock = vi.fn().mockResolvedValueOnce({ ok: false, status: 401 }).mockResolvedValue({ ok: true, status: 200 });
      vi.stubGlobal('fetch', fetchMock);
      const store = await AsyncStorageSync.init(baseConfig);
      await store.save('invoices', { id: '1' });

      await store.flushWithResult();
      const second = await store.flushWithResult();

      expect(second.synced).toBe(1);
    });

    it('does not lose records on concurrent saves to one collection', async () => {
      const store = await AsyncStorageSync.init(baseConfig);
      await Promise.all([1, 2, 3, 4, 5].map((n) => store.save('invoices', { id: String(n) })));

      expect(await store.getAll('invoices')).toHaveLength(5);
      expect(store.getQueue()).toHaveLength(5);
    });

    it.each([408, 425, 429])('retries on HTTP %i instead of failing permanently', async (status) => {
      vi.stubGlobal('fetch', vi.fn(async () => ({ ok: false, status })));
      const store = await AsyncStorageSync.init(baseConfig);
      const record = await store.save('invoices', { id: '1' });

      const result = await store.flushWithResult();

      expect(result.items[0].status).toBe('retried');
      expect(store.getQueue()[0].retries).toBe(1);
      expect((await store.getById('invoices', record.meta.id))?.meta.synced).toBe('pending');
    });

    it('marks the record failed once retries are used up', async () => {
      vi.useFakeTimers();
      try {
        vi.stubGlobal('fetch', vi.fn(async () => ({ ok: false, status: 503 })));
        const store = await AsyncStorageSync.init(baseConfig);
        const record = await store.save('invoices', { id: '1' });

        for (let i = 0; i < 5; i++) {
          await store.flushWithResult();
          vi.advanceTimersByTime(60_000);
        }

        expect(store.getQueue()).toHaveLength(0);
        expect((await store.getById('invoices', record.meta.id))?.meta.synced).toBe('failed');
      } finally {
        vi.useRealTimers();
      }
    });

    it('counts backoff from the last attempt, not from when the item was created', async () => {
      vi.useFakeTimers();
      try {
        const fetchMock = vi.fn(async () => ({ ok: false, status: 503 }));
        vi.stubGlobal('fetch', fetchMock);
        const store = await AsyncStorageSync.init(baseConfig);
        await store.save('invoices', { id: '1' });

        vi.advanceTimersByTime(10 * 60_000); // item is old
        await store.flushWithResult(); // fails, retries = 1
        const again = await store.flushWithResult(); // immediately after: must wait

        expect(again.items[0].status).toBe('deferred-backoff');
        expect(fetchMock).toHaveBeenCalledTimes(1);
      } finally {
        vi.useRealTimers();
      }
    });

    it('deleteById also drops the queued upload', async () => {
      const store = await AsyncStorageSync.init(baseConfig);
      const record = await store.save('invoices', { id: '1' });

      await store.deleteById('invoices', record.meta.id);

      expect(store.getQueue()).toHaveLength(0);
    });

    it('overwrite replaces the queued upload instead of adding a second one', async () => {
      const store = await AsyncStorageSync.init({ ...baseConfig, duplicateStrategy: 'overwrite' });
      await store.save('invoices', { amount: 1 }, { type: 'invoice' });
      await store.save('invoices', { amount: 2 }, { type: 'invoice' });

      const queue = store.getQueue();
      expect(queue).toHaveLength(1);
      expect(JSON.parse(queue[0].payload).data.amount).toBe(2);
    });

    it('syncById only matches the given collection', async () => {
      const fetchMock = vi.fn(async () => ({ ok: true, status: 200 }));
      vi.stubGlobal('fetch', fetchMock);
      const store = await AsyncStorageSync.init({ ...baseConfig, idResolver: () => 'same-id' });
      await store.save('a', { x: 1 });
      await store.save('b', { x: 2 });

      await store.syncById('b', 'same-id');

      expect(fetchMock).toHaveBeenCalledTimes(1);
      expect(store.getQueue().filter((item) => !item.synced).map((item) => item.key)).toEqual(['a']);
    });

    it('keeps unreadable queue data in a backup key instead of erasing it', async () => {
      memoryStorage.data.set('asyncstorage::__queue__', '{not json');

      const store = await AsyncStorageSync.init(baseConfig);

      expect(store.getQueue()).toHaveLength(0);
      expect(memoryStorage.data.get('asyncstorage::__queue__.corrupt')).toBe('{not json');
    });

    it('destroy only removes this library keys', async () => {
      memoryStorage.data.set('app-own-key', 'keep me');
      const store = await AsyncStorageSync.init(baseConfig);
      await store.save('invoices', { id: '1' });

      await store.destroy();

      expect(memoryStorage.data.get('app-own-key')).toBe('keep me');
      expect([...memoryStorage.data.keys()].filter((k) => k.startsWith('asyncstorage::'))).toEqual([]);
    });

    it('deletes expired records on the next launch when onSyncSuccess is ttl', async () => {
      vi.stubGlobal('fetch', vi.fn(async () => ({ ok: true, status: 200 })));
      const config = { ...baseConfig, onSyncSuccess: 'ttl' as const, ttl: 1000 };
      const first = await AsyncStorageSync.init(config);
      await first.save('invoices', { id: '1' });
      await first.flushWithResult();
      expect(await first.getAll('invoices')).toHaveLength(1);
      reopen();

      await new Promise((resolve) => setTimeout(resolve, 1100));
      const second = await AsyncStorageSync.init(config);

      expect(await second.getAll('invoices')).toHaveLength(0);
    });
  });
});
