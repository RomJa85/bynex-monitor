// AUTO-GENERATED from extension/history-journal.js — do not edit.
// Source of truth: extension/history-journal.js
// Build: node scripts/build-classic-journal.mjs
(function (global) {
    "use strict";
// History journal for BYNEX balance events.
// Single key, status field. Inject storage and fetch for testability.

const HISTORY_JOURNAL_KEY = "bynexHistoryJournal";
const HISTORY_QUEUE_KEY = "bynexHistoryQueue";
const HISTORY_DEAD_KEY = "bynexHistoryDeadLetter";
const HISTORY_MAX_JOURNAL = 80;
const HISTORY_MAX_ATTEMPTS = 8;
const HISTORY_DELIVERED_KEEP = 10; // keep last N delivered for diagnostics

function createHistoryJournal({ storage, fetchImpl = globalThis.fetch, now = () => Date.now(), log = console }) {
    let lock = Promise.resolve();
    function withLock(fn) {
        const run = lock.then(fn, fn);
        lock = run.then(() => {}, () => {});
        return run;
    }

    async function loadJournal() {
        const data = await storage.get(HISTORY_JOURNAL_KEY);
        const j = data[HISTORY_JOURNAL_KEY];
        if (j == null) return [];
        if (!Array.isArray(j)) throw new Error("history journal corrupted");
        return j;
    }

    async function saveJournal(journal) {
        await storage.set({ [HISTORY_JOURNAL_KEY]: journal });
        return true;
    }

    function pruneDelivered(journal) {
        const delivered = journal.filter(e => e.status === "delivered");
        if (delivered.length <= HISTORY_DELIVERED_KEEP) return journal;
        // Keep the most recent N delivered; never touch pending/dead_letter
        const keepIds = new Set(
            delivered.slice(-HISTORY_DELIVERED_KEEP).map(e => e.event_id)
        );
        return journal.filter(e => e.status !== "delivered" || keepIds.has(e.event_id));
    }

    async function migrateIfNeeded(journal) {
        const old = await storage.get([HISTORY_QUEUE_KEY, HISTORY_DEAD_KEY]);
        const queue = Array.isArray(old[HISTORY_QUEUE_KEY]) ? old[HISTORY_QUEUE_KEY] : [];
        const dead = Array.isArray(old[HISTORY_DEAD_KEY]) ? old[HISTORY_DEAD_KEY] : [];
        if (!queue.length && !dead.length) return journal;
        const known = new Set(journal.map(e => e.event_id));
        // Prefer dead-letter when the same event_id exists in both sources.
        for (const item of dead) {
            if (!item || !item.event_id || known.has(item.event_id)) continue;
            journal.push({
                event_id: item.event_id,
                assets: item.assets,
                attempts: item.attempts || 0,
                nextAttemptAt: item.nextAttemptAt || now(),
                status: "dead_letter",
                reason: item.reason || "migrated",
                failedAt: item.failedAt || now()
            });
            known.add(item.event_id);
        }
        for (const item of queue) {
            if (!item || !item.event_id || known.has(item.event_id)) continue;
            journal.push({
                event_id: item.event_id,
                assets: item.assets,
                attempts: item.attempts || 0,
                nextAttemptAt: item.nextAttemptAt || now(),
                status: "pending"
            });
            known.add(item.event_id);
        }
        // Save new journal first; only then remove old keys
        await saveJournal(journal);
        await storage.remove([HISTORY_QUEUE_KEY, HISTORY_DEAD_KEY]);
        return journal;
    }

    async function enqueueHistoryEvent(eventId, assets) {
        return withLock(async () => {
            let journal = await loadJournal();
            journal = await migrateIfNeeded(journal);
            if (journal.some(e => e.event_id === eventId)) return false;
            // Capacity is total journal size after prune of excess delivered
            journal = pruneDelivered(journal);
            if (journal.length >= HISTORY_MAX_JOURNAL) {
                log.error("[BYNEX Monitor] История: журнал заполнен, событие отклонено", eventId);
                throw new Error("journal full");
            }
            journal.push({
                event_id: eventId,
                assets,
                attempts: 0,
                nextAttemptAt: now(),
                status: "pending"
            });
            await saveJournal(journal);
            return true;
        });
    }

    async function flushHistoryQueue(historyEndpoint) {
        return withLock(async () => {
            let journal;
            try {
                journal = await loadJournal();
                journal = await migrateIfNeeded(journal);
            } catch (e) {
                log.error("[BYNEX Monitor] История: ошибка чтения журнала", e.message);
                return;
            }
            const ts = now();
            let changed = false;
            for (const item of journal) {
                if (item.status !== "pending") continue;
                if (item.attempts >= HISTORY_MAX_ATTEMPTS) {
                    item.status = "dead_letter";
                    item.reason = "max_attempts_exceeded";
                    item.failedAt = ts;
                    changed = true;
                    log.warn("[BYNEX Monitor] История: dead-letter", item.event_id);
                    continue;
                }
                if (item.nextAttemptAt > ts) continue;
                try {
                    const res = await fetchImpl(historyEndpoint.toString(), {
                        method: "POST",
                        headers: { "Content-Type": "application/json" },
                        body: JSON.stringify({ event_id: item.event_id, assets: item.assets }),
                        cache: "no-store",
                        credentials: "omit"
                    });
                    if (!res.ok) throw new Error("HTTP " + res.status);
                    const body = await res.json();
                    if (body?.ok !== true) throw new Error("ok !== true");
                    item.status = "delivered";
                    changed = true;
                } catch (err) {
                    item.attempts += 1;
                    item.nextAttemptAt = ts + Math.min(300000, 2000 * Math.pow(2, item.attempts));
                    changed = true;
                    log.warn("[BYNEX Monitor] История: повтор", item.event_id, err.message);
                }
            }
            if (changed) {
                journal = pruneDelivered(journal);
                await saveJournal(journal);
            }
        });
    }

    return { enqueueHistoryEvent, flushHistoryQueue, loadJournal, migrateIfNeeded };
}

    global.BynexHistoryJournal = {
        createHistoryJournal,
        HISTORY_JOURNAL_KEY,
        HISTORY_QUEUE_KEY,
        HISTORY_DEAD_KEY,
        HISTORY_MAX_JOURNAL,
        HISTORY_MAX_ATTEMPTS,
        HISTORY_DELIVERED_KEEP
    };
})(globalThis);
