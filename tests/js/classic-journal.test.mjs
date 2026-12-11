import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createContext, runInContext } from 'node:vm';

test('classic build exposes createHistoryJournal on globalThis', () => {
    const code = readFileSync(new URL('../../extension/history-journal-classic.js', import.meta.url), 'utf8');
    const sandbox = { globalThis: {}, console };
    sandbox.globalThis = sandbox;
    const context = createContext(sandbox);
    runInContext(code, context);
    assert.equal(typeof sandbox.BynexHistoryJournal, 'object');
    assert.equal(typeof sandbox.BynexHistoryJournal.createHistoryJournal, 'function');
    assert.equal(typeof sandbox.BynexHistoryJournal.HISTORY_MAX_JOURNAL, 'number');
    assert.equal(typeof sandbox.BynexHistoryJournal.HISTORY_DELIVERED_KEEP, 'number');
});

test('classic factory produces working journal', async () => {
    const code = readFileSync(new URL('../../extension/history-journal-classic.js', import.meta.url), 'utf8');
    const sandbox = { globalThis: {}, console };
    sandbox.globalThis = sandbox;
    const context = createContext(sandbox);
    runInContext(code, context);

    const store = {};
    const storage = {
        async get(keys) {
            if (typeof keys === 'string') return { [keys]: store[keys] };
            const out = {};
            for (const k of keys) out[k] = store[k];
            return out;
        },
        async set(obj) { Object.assign(store, obj); },
        async remove(keys) { for (const k of keys) delete store[k]; },
    };
    const journal = sandbox.BynexHistoryJournal.createHistoryJournal({
        storage,
        fetchImpl: async () => ({ ok: true, json: async () => ({ ok: true }) }),
        log: { error() {}, warn() {}, info() {} },
    });
    await journal.enqueueHistoryEvent('classic-test', [{ currency: 'BYN' }]);
    const loaded = await journal.loadJournal();
    assert.equal(loaded.length, 1);
    assert.equal(loaded[0].event_id, 'classic-test');
    assert.equal(loaded[0].status, 'pending');
});
