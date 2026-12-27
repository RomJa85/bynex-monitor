import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

const source = fs.readFileSync(new URL('../../extension/wallet-bridge.js', import.meta.url), 'utf8');
const helperMatch = source.match(/function isValidTransactionAmount\(amount\) \{[\s\S]*?\n    \}/);
assert.ok(helperMatch, 'wallet-bridge.js must define isValidTransactionAmount');
const isValidTransactionAmount = vm.runInNewContext('(' + helperMatch[0] + ')');

test('accepts ordinary decimal transaction amounts', () => {
    for (const amount of ['2', '2.11', '0.5', '.5', '2.', '1e-3', '1.25E+2']) {
        assert.equal(isValidTransactionAmount(amount), true, amount);
    }
});

test('rejects missing, malformed, non-finite and non-positive amounts', () => {
    for (const amount of ['', ' ', 'abc', '2,11', '0', '-1', 'Infinity', 'NaN', '1e999']) {
        assert.equal(isValidTransactionAmount(amount), false, JSON.stringify(amount));
    }
});
