// Builds a classic (non-module) content-script version of history-journal.js
// Source of truth remains the ES module; this script produces the Chrome-loadable file.
import { readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const src = readFileSync(join(root, "extension/history-journal.js"), "utf8");

let body = src
    .replace(/^export const /gm, "const ")
    .replace(/^export function /gm, "function ");

const classic = `// AUTO-GENERATED from extension/history-journal.js — do not edit.
// Source of truth: extension/history-journal.js
// Build: node scripts/build-classic-journal.mjs
(function (global) {
    "use strict";
${body}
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
`;

writeFileSync(join(root, "extension/history-journal-classic.js"), classic);
console.log("Wrote extension/history-journal-classic.js");
