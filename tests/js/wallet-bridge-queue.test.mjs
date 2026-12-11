import { test } from 'node:test';
import assert from 'node:assert/strict';

function createMockStorage() {
    const store = {};
    return {
        store,
        failGet: false,
        failSet: false,
        async get(key) {
            if (this.failGet) throw new Error("get failed");
            const v = store[key];
            return { [key]: v == null ? v : JSON.parse(JSON.stringify(v)) };
        },
        async set(obj) {
            if (this.failSet) throw new Error("set failed");
            for (const k of Object.keys(obj)) {
                store[k] = JSON.parse(JSON.stringify(obj[k]));
            }
        },
    };
}

function makeQueue(storage) {
    const KEY = "bynexHistoryJournal";
    const MAX = 3;
    const MAX_ATTEMPTS = 3;
    let lock = Promise.resolve();
    function withLock(fn) {
        const run = lock.then(fn, fn);
        lock = run.then(() => {}, () => {});
        return run;
    }
    async function loadJournal() {
        const data = await storage.get(KEY);
        const j = data[KEY];
        if (j == null) return [];
        if (!Array.isArray(j)) throw new Error("corrupted");
        return j;
    }
    async function saveJournal(j) {
        await storage.set({ [KEY]: j });
    }
    async function enqueueHistoryEvent(eventId, assets) {
        return withLock(async () => {
            const journal = await loadJournal();
            if (journal.some(e => e.event_id === eventId)) return false;
            const active = journal.filter(e => e.status !== "delivered");
            if (active.length >= MAX) throw new Error("journal full");
            journal.push({ event_id: eventId, assets, attempts: 0, nextAttemptAt: Date.now(), status: "pending" });
            await saveJournal(journal);
            return true;
        });
    }
    async function flushHistoryQueue(endpoint, fetchImpl) {
        return withLock(async () => {
            const journal = await loadJournal();
            let changed = false;
            for (const item of journal) {
                if (item.status !== "pending") continue;
                if (item.attempts >= MAX_ATTEMPTS) {
                    item.status = "dead_letter";
                    item.reason = "max_attempts_exceeded";
                    changed = true;
                    continue;
                }
                if (item.nextAttemptAt > Date.now()) continue;
                try {
                    const res = await fetchImpl(endpoint, item);
                    if (!res.ok) throw new Error("HTTP");
                    if (res.body?.ok !== true) throw new Error("not ok");
                    item.status = "delivered";
                    changed = true;
                } catch {
                    item.attempts += 1;
                    item.nextAttemptAt = Date.now() + 1000;
                    changed = true;
                }
            }
            if (changed) await saveJournal(journal);
        });
    }
    function ids(status) {
        return loadJournal().then(j => j.filter(e => e.status === status).map(e => e.event_id));
    }
    return { enqueueHistoryEvent, flushHistoryQueue, loadJournal, ids, MAX, MAX_ATTEMPTS };
}

test('parallel enqueue different ids', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    await Promise.all([q.enqueueHistoryEvent("a", []), q.enqueueHistoryEvent("b", [])]);
    const j = await q.loadJournal();
    assert.equal(j.length, 2);
});

test('duplicate event_id rejected', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    await q.enqueueHistoryEvent("same", []);
    const r = await q.enqueueHistoryEvent("same", []);
    assert.equal(r, false);
    assert.equal((await q.loadJournal()).length, 1);
});

test('successful POST marks delivered', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    await q.enqueueHistoryEvent("ok", []);
    await q.flushHistoryQueue("x", async () => ({ ok: true, body: { ok: true } }));
    const pending = await q.ids("pending");
    const delivered = await q.ids("delivered");
    assert.equal(pending.length, 0);
    assert.equal(delivered.length, 1);
});

test('HTTP 500 keeps pending', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    await q.enqueueHistoryEvent("fail", []);
    await q.flushHistoryQueue("x", async () => ({ ok: false }));
    const j = await q.loadJournal();
    assert.equal(j[0].status, "pending");
    assert.equal(j[0].attempts, 1);
});

test('max attempts becomes dead_letter in same journal', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    await q.enqueueHistoryEvent("dead", []);
    const j = await q.loadJournal();
    j[0].attempts = q.MAX_ATTEMPTS;
    await s.set({ bynexHistoryJournal: j });
    await q.flushHistoryQueue("x", async () => ({ ok: true, body: { ok: true } }));
    const j2 = await q.loadJournal();
    assert.equal(j2[0].status, "dead_letter");
    assert.equal(j2[0].event_id, "dead");
});

test('journal full rejects new event without losing old', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    for (let i = 0; i < q.MAX; i++) await q.enqueueHistoryEvent("e" + i, []);
    await assert.rejects(() => q.enqueueHistoryEvent("extra", []));
    const j = await q.loadJournal();
    assert.equal(j.length, q.MAX);
    assert.ok(!j.some(e => e.event_id === "extra"));
});

test('set failure on enqueue does not lose existing', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    await q.enqueueHistoryEvent("keep", []);
    s.failSet = true;
    await assert.rejects(() => q.enqueueHistoryEvent("new", []));
    s.failSet = false;
    const j = await q.loadJournal();
    assert.equal(j.length, 1);
    assert.equal(j[0].event_id, "keep");
});

test('get failure is not empty queue', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    s.failGet = true;
    await assert.rejects(() => q.enqueueHistoryEvent("x", []));
});

test('restart recovers pending events', async () => {
    const s = createMockStorage();
    const q1 = makeQueue(s);
    await q1.enqueueHistoryEvent("survives", []);
    // Simulate restart: new queue instance, same storage
    const q2 = makeQueue(s);
    const j = await q2.loadJournal();
    assert.equal(j.length, 1);
    assert.equal(j[0].status, "pending");
    assert.equal(j[0].event_id, "survives");
});

test('parallel enqueue and flush no loss', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    await q.enqueueHistoryEvent("p1", []);
    await Promise.all([
        q.enqueueHistoryEvent("p2", []),
        q.flushHistoryQueue("x", async () => ({ ok: true, body: { ok: true } })),
    ]);
    const j = await q.loadJournal();
    const ids = j.map(e => e.event_id).sort();
    assert.deepEqual(ids, ["p1", "p2"]);
});

test('dead_letter never auto-drops old entries', async () => {
    const s = createMockStorage();
    const q = makeQueue(s);
    await q.enqueueHistoryEvent("old", []);
    const j = await q.loadJournal();
    j[0].status = "dead_letter";
    await s.set({ bynexHistoryJournal: j });
    // Adding more should not remove the dead one
    await q.enqueueHistoryEvent("new", []);
    const j2 = await q.loadJournal();
    assert.ok(j2.some(e => e.event_id === "old" && e.status === "dead_letter"));
});
