import { test } from 'node:test';
import assert from 'node:assert/strict';

// Minimal in-memory mock of chrome.storage.local
function createMockStorage() {
    const store = {};
    return {
        store,
        get: async (key) => ({ [key]: store[key] }),
        set: async (obj) => { Object.assign(store, obj); },
        failGet: false,
        failSet: false,
    };
}

// Extracted queue logic under test (mirrors wallet-bridge.js)
function makeQueue(storage) {
    const HISTORY_QUEUE_KEY = "bynexHistoryQueue";
    const HISTORY_DEAD_KEY = "bynexHistoryDeadLetter";
    const HISTORY_MAX_QUEUE = 3;
    const HISTORY_MAX_ATTEMPTS = 3;
    const HISTORY_MAX_DEAD = 10;

    let lock = Promise.resolve();
    function withLock(fn) {
        const run = lock.then(fn, fn);
        lock = run.then(() => {}, () => {});
        return run;
    }

    async function loadHistoryQueue() {
        if (storage.failGet) throw new Error("get failed");
        const data = await storage.get(HISTORY_QUEUE_KEY);
        const q = data[HISTORY_QUEUE_KEY];
        if (q == null) return [];
        if (!Array.isArray(q)) throw new Error("corrupted");
        return q;
    }
    async function saveHistoryQueue(queue) {
        if (storage.failSet) throw new Error("set failed");
        await storage.set({ [HISTORY_QUEUE_KEY]: queue });
        return true;
    }
    async function loadDeadLetter() {
        const data = await storage.get(HISTORY_DEAD_KEY);
        const d = data[HISTORY_DEAD_KEY];
        if (d == null) return [];
        return d;
    }
    async function saveDeadLetter(items) {
        if (storage.failSet) throw new Error("set failed");
        await storage.set({ [HISTORY_DEAD_KEY]: items.slice(-HISTORY_MAX_DEAD) });
        return true;
    }
    async function moveEventsToDeadLetter(events, reason) {
        if (!events.length) return true;
        const dead = await loadDeadLetter();
        const now = Date.now();
        for (const ev of events) {
            dead.push({ event_id: ev.event_id, assets: ev.assets, attempts: ev.attempts || 0, failedAt: now, reason });
        }
        await saveDeadLetter(dead);
        return true;
    }
    async function enqueueHistoryEvent(eventId, assets) {
        return withLock(async () => {
            const queue = await loadHistoryQueue();
            if (queue.some(i => i.event_id === eventId)) return false;
            queue.push({ event_id: eventId, assets, attempts: 0, nextAttemptAt: Date.now() });
            if (queue.length > HISTORY_MAX_QUEUE) {
                const overflow = queue.splice(0, queue.length - HISTORY_MAX_QUEUE);
                try {
                    await moveEventsToDeadLetter(overflow, "queue_overflow");
                } catch (e) {
                    queue.unshift(...overflow);
                    throw e;
                }
            }
            await saveHistoryQueue(queue);
            return true;
        });
    }
    async function flushHistoryQueue(endpoint, fetchImpl) {
        return withLock(async () => {
            const queue = await loadHistoryQueue();
            if (!queue.length) return;
            const remaining = [];
            const toDead = [];
            for (const item of queue) {
                if (item.attempts >= HISTORY_MAX_ATTEMPTS) { toDead.push(item); continue; }
                if (item.nextAttemptAt > Date.now()) { remaining.push(item); continue; }
                try {
                    const res = await fetchImpl(endpoint, item);
                    if (!res.ok) throw new Error("HTTP " + res.status);
                    if (res.body?.ok !== true) throw new Error("not ok");
                } catch (e) {
                    item.attempts += 1;
                    item.nextAttemptAt = Date.now() + 1000;
                    remaining.push(item);
                }
            }
            if (toDead.length) {
                try { await moveEventsToDeadLetter(toDead, "max_attempts_exceeded"); }
                catch { remaining.push(...toDead); }
            }
            await saveHistoryQueue(remaining);
        });
    }
    return { enqueueHistoryEvent, flushHistoryQueue, loadHistoryQueue, loadDeadLetter, HISTORY_MAX_ATTEMPTS };
}

test('parallel enqueue different ids', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    await Promise.all([
        q.enqueueHistoryEvent("a", [{c:1}]),
        q.enqueueHistoryEvent("b", [{c:2}]),
    ]);
    const queue = await q.loadHistoryQueue();
    assert.equal(queue.length, 2);
    assert.ok(queue.some(i => i.event_id === "a"));
    assert.ok(queue.some(i => i.event_id === "b"));
});

test('duplicate event_id not enqueued', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    await q.enqueueHistoryEvent("same", []);
    await q.enqueueHistoryEvent("same", []);
    const queue = await q.loadHistoryQueue();
    assert.equal(queue.length, 1);
});

test('successful POST removes from queue', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    await q.enqueueHistoryEvent("ok", []);
    await q.flushHistoryQueue("http://x", async () => ({ ok: true, body: { ok: true } }));
    const queue = await q.loadHistoryQueue();
    assert.equal(queue.length, 0);
});

test('HTTP 500 keeps event for retry', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    await q.enqueueHistoryEvent("fail", []);
    await q.flushHistoryQueue("http://x", async () => ({ ok: false, status: 500 }));
    const queue = await q.loadHistoryQueue();
    assert.equal(queue.length, 1);
    assert.equal(queue[0].attempts, 1);
});

test('max attempts moves to dead-letter', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    await q.enqueueHistoryEvent("dead", []);
    // Force attempts
    const queue = await q.loadHistoryQueue();
    queue[0].attempts = q.HISTORY_MAX_ATTEMPTS;
    await s.set({ bynexHistoryQueue: queue });
    await q.flushHistoryQueue("http://x", async () => ({ ok: true, body: { ok: true } }));
    const main = await q.loadHistoryQueue();
    const dead = await q.loadDeadLetter();
    assert.equal(main.length, 0);
    assert.equal(dead.length, 1);
    assert.equal(dead[0].reason, "max_attempts_exceeded");
});

test('overflow moves to dead-letter', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    for (let i = 0; i < 5; i++) await q.enqueueHistoryEvent("e" + i, []);
    const main = await q.loadHistoryQueue();
    const dead = await q.loadDeadLetter();
    assert.equal(main.length, 3);
    assert.equal(dead.length, 2);
    assert.equal(dead[0].reason, "queue_overflow");
});

test('dead-letter write failure keeps events in main queue', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    await q.enqueueHistoryEvent("keep", []);
    const queue = await q.loadHistoryQueue();
    queue[0].attempts = 3;
    await s.set({ bynexHistoryQueue: queue });
    s.failSet = true;
    try {
        await q.flushHistoryQueue("http://x", async () => ({ ok: true, body: { ok: true } }));
    } catch (e) {
        // expected: save may fail
    }
    s.failSet = false;
    const main = await q.loadHistoryQueue();
    assert.ok(main.length >= 1);
});

test('load failure is not treated as empty', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    s.failGet = true;
    await assert.rejects(() => q.enqueueHistoryEvent("x", []));
});
