import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createHistoryJournal, HISTORY_MAX_JOURNAL, HISTORY_DELIVERED_KEEP } from '../../extension/history-journal.js';

function createMockStorage(initial = {}) {
    const store = { ...initial };
    return {
        store,
        failGet: false,
        failSet: false,
        async get(keys) {
            if (this.failGet) throw new Error("get failed");
            if (typeof keys === "string") return { [keys]: clone(store[keys]) };
            const out = {};
            for (const k of keys) out[k] = clone(store[k]);
            return out;
        },
        async set(obj) {
            if (this.failSet) throw new Error("set failed");
            for (const k of Object.keys(obj)) store[k] = clone(obj[k]);
        },
        async remove(keys) {
            for (const k of keys) delete store[k];
        },
    };
}
function clone(v) { return v == null ? v : JSON.parse(JSON.stringify(v)); }

function make(storage, fetchImpl) {
    return createHistoryJournal({
        storage,
        fetchImpl: fetchImpl || (async () => ({ ok: true, json: async () => ({ ok: true }) })),
        log: { error() {}, warn() {}, info() {} },
    });
}

test('parallel enqueue different ids', async () => {
    const s = createMockStorage();
    const q = make(s);
    await Promise.all([q.enqueueHistoryEvent("a", []), q.enqueueHistoryEvent("b", [])]);
    const j = await q.loadJournal();
    assert.equal(j.length, 2);
});

test('duplicate event_id rejected', async () => {
    const s = createMockStorage();
    const q = make(s);
    await q.enqueueHistoryEvent("same", []);
    assert.equal(await q.enqueueHistoryEvent("same", []), false);
    assert.equal((await q.loadJournal()).length, 1);
});

test('successful POST marks delivered', async () => {
    const s = createMockStorage();
    const q = make(s);
    await q.enqueueHistoryEvent("ok", []);
    await q.flushHistoryQueue("http://x");
    const j = await q.loadJournal();
    assert.equal(j[0].status, "delivered");
});

test('HTTP 500 keeps pending', async () => {
    const s = createMockStorage();
    const q = make(s, async () => ({ ok: false, status: 500, json: async () => ({}) }));
    await q.enqueueHistoryEvent("fail", []);
    await q.flushHistoryQueue("http://x");
    const j = await q.loadJournal();
    assert.equal(j[0].status, "pending");
    assert.equal(j[0].attempts, 1);
});

test('bad JSON keeps pending', async () => {
    const s = createMockStorage();
    const q = make(s, async () => ({ ok: true, json: async () => { throw new Error("bad json"); } }));
    await q.enqueueHistoryEvent("bad", []);
    await q.flushHistoryQueue("http://x");
    assert.equal((await q.loadJournal())[0].status, "pending");
});

test('ok not true keeps pending', async () => {
    const s = createMockStorage();
    const q = make(s, async () => ({ ok: true, json: async () => ({ ok: false }) }));
    await q.enqueueHistoryEvent("no", []);
    await q.flushHistoryQueue("http://x");
    assert.equal((await q.loadJournal())[0].status, "pending");
});

test('max attempts becomes dead_letter', async () => {
    const s = createMockStorage();
    const q = make(s);
    await q.enqueueHistoryEvent("dead", []);
    const j = await q.loadJournal();
    j[0].attempts = 8;
    await s.set({ bynexHistoryJournal: j });
    await q.flushHistoryQueue("http://x");
    assert.equal((await q.loadJournal())[0].status, "dead_letter");
});

test('delivered pruned after keep limit', async () => {
    const s = createMockStorage();
    let n = 0;
    const q = createHistoryJournal({
        storage: s,
        fetchImpl: async () => ({ ok: true, json: async () => ({ ok: true }) }),
        log: { error() {}, warn() {}, info() {} },
    });
    for (let i = 0; i < HISTORY_DELIVERED_KEEP + 5; i++) {
        await q.enqueueHistoryEvent("d" + i, []);
        await q.flushHistoryQueue("http://x");
    }
    const j = await q.loadJournal();
    const delivered = j.filter(e => e.status === "delivered");
    assert.ok(delivered.length <= HISTORY_DELIVERED_KEEP);
    assert.equal(j.filter(e => e.status === "pending").length, 0);
});

test('pending and dead_letter not pruned', async () => {
    const s = createMockStorage();
    const q = make(s);
    await q.enqueueHistoryEvent("pend", []);
    await q.enqueueHistoryEvent("dead", []);
    const j = await q.loadJournal();
    j[1].status = "dead_letter";
    await s.set({ bynexHistoryJournal: j });
    // Force prune by adding many delivered via direct set then enqueue
    const many = [...j];
    for (let i = 0; i < 20; i++) many.push({ event_id: "x" + i, assets: [], attempts: 0, nextAttemptAt: 0, status: "delivered" });
    await s.set({ bynexHistoryJournal: many });
    await q.enqueueHistoryEvent("new", []);
    const after = await q.loadJournal();
    assert.ok(after.some(e => e.event_id === "pend" && e.status === "pending"));
    assert.ok(after.some(e => e.event_id === "dead" && e.status === "dead_letter"));
});

test('journal full rejects without dropping unconfirmed', async () => {
    const s = createMockStorage();
    const q = make(s);
    const pre = [];
    for (let i = 0; i < HISTORY_MAX_JOURNAL; i++) pre.push({ event_id: "p" + i, assets: [], attempts: 0, nextAttemptAt: 0, status: "pending" });
    await s.set({ bynexHistoryJournal: pre });
    await assert.rejects(() => q.enqueueHistoryEvent("extra", []));
    const j = await q.loadJournal();
    assert.equal(j.filter(e => e.status === "pending").length, HISTORY_MAX_JOURNAL);
    assert.ok(!j.some(e => e.event_id === "extra"));
});

test('set failure after successful POST keeps pending', async () => {
    const s = createMockStorage();
    let calls = 0;
    const q = createHistoryJournal({
        storage: s,
        fetchImpl: async () => ({ ok: true, json: async () => ({ ok: true }) }),
        log: { error() {}, warn() {}, info() {} },
    });
    await q.enqueueHistoryEvent("post-fail-save", []);
    s.failSet = true;
    await q.flushHistoryQueue("http://x").catch(() => {}); // save fails; event stays pending
    s.failSet = false;
    const j = await q.loadJournal();
    assert.equal(j[0].status, "pending");
    // Server is idempotent by event_id; retry succeeds
    await q.flushHistoryQueue("http://x");
    assert.equal((await q.loadJournal())[0].status, "delivered");
});

test('get failure is not empty', async () => {
    const s = createMockStorage();
    const q = make(s);
    s.failGet = true;
    await assert.rejects(() => q.enqueueHistoryEvent("x", []));
});

test('restart recovers pending', async () => {
    const s = createMockStorage();
    const q1 = make(s);
    await q1.enqueueHistoryEvent("survives", []);
    const q2 = make(s);
    const j = await q2.loadJournal();
    assert.equal(j[0].event_id, "survives");
    assert.equal(j[0].status, "pending");
});

test('migrate old queue only', async () => {
    const s = createMockStorage({ bynexHistoryQueue: [{ event_id: "old1", assets: [], attempts: 1, nextAttemptAt: 0 }] });
    const q = make(s);
    await q.enqueueHistoryEvent("new", []);
    const j = await q.loadJournal();
    assert.ok(j.some(e => e.event_id === "old1" && e.status === "pending"));
    assert.ok(j.some(e => e.event_id === "new"));
    assert.equal(s.store.bynexHistoryQueue, undefined);
});

test('migrate queue and dead-letter', async () => {
    const s = createMockStorage({
        bynexHistoryQueue: [{ event_id: "q1", assets: [], attempts: 0, nextAttemptAt: 0 }],
        bynexHistoryDeadLetter: [{ event_id: "d1", assets: [], attempts: 5, reason: "max", failedAt: 1 }],
    });
    const q = make(s);
    await q.flushHistoryQueue("http://x");
    const j = await q.loadJournal();
    assert.ok(j.some(e => e.event_id === "q1"));
    assert.ok(j.some(e => e.event_id === "d1" && e.status === "dead_letter"));
});

test('migrate fails if new journal save fails', async () => {
    const s = createMockStorage({ bynexHistoryQueue: [{ event_id: "keep", assets: [], attempts: 0, nextAttemptAt: 0 }] });
    const q = make(s);
    s.failSet = true;
    await assert.rejects(() => q.enqueueHistoryEvent("x", []));
    assert.ok(Array.isArray(s.store.bynexHistoryQueue));
});

test('repeat migration no duplicates', async () => {
    const s = createMockStorage({ bynexHistoryQueue: [{ event_id: "once", assets: [], attempts: 0, nextAttemptAt: 0 }] });
    const q = make(s);
    await q.enqueueHistoryEvent("a", []);
    // Old key already removed; second call should not duplicate
    await q.enqueueHistoryEvent("b", []);
    const j = await q.loadJournal();
    assert.equal(j.filter(e => e.event_id === "once").length, 1);
});

test('same event_id in old and new not duplicated', async () => {
    const s = createMockStorage({
        bynexHistoryJournal: [{ event_id: "shared", assets: [], attempts: 0, nextAttemptAt: 0, status: "pending" }],
        bynexHistoryQueue: [{ event_id: "shared", assets: [], attempts: 0, nextAttemptAt: 0 }],
    });
    const q = make(s);
    await q.enqueueHistoryEvent("other", []);
    const j = await q.loadJournal();
    assert.equal(j.filter(e => e.event_id === "shared").length, 1);
});

test('same event_id in queue and dead-letter prefers dead_letter', async () => {
    const s = createMockStorage({
        bynexHistoryQueue: [{ event_id: "both", assets: [], attempts: 0, nextAttemptAt: 0 }],
        bynexHistoryDeadLetter: [{ event_id: "both", assets: [], attempts: 8, reason: "max", failedAt: 1 }],
    });
    const q = make(s);
    await q.flushHistoryQueue("http://x");
    const j = await q.loadJournal();
    const hits = j.filter(e => e.event_id === "both");
    assert.equal(hits.length, 1);
    assert.equal(hits[0].status, "dead_letter");
});
