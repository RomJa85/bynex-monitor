import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const sw = readFileSync(new URL('../../extension/service-worker.js', import.meta.url), 'utf8');
const bridge = readFileSync(new URL('../../extension/wallet-bridge.js', import.meta.url), 'utf8');
const manifest = JSON.parse(readFileSync(new URL('../../extension/manifest.json', import.meta.url), 'utf8'));

const ALLOWED = [
    "/api/wallet-balance",
    "/api/wallet-assets",
    "/api/wallet-extended",
    "/api/bynex-connection",
    "/api/orders/snapshot",
    "/api/orders/transactions",
];

test('service worker allowlists all local API routes', () => {
    for (const path of ALLOWED) {
        assert.match(sw, new RegExp(path.replace(/\//g, '\\/')));
    }
    assert.match(sw, /BYNEX_API/);
    assert.match(sw, /return true/);
});

test('wallet-bridge has no direct fetch to local API', () => {
    const fetches = [...bridge.matchAll(/fetch\(([^)]*)\)/g)].map(m => m[1]);
    for (const arg of fetches) {
        assert.ok(!arg.includes('apiUrl') && !arg.includes('Endpoint') && !arg.includes('endpoint'),
            'direct local fetch still present: ' + arg);
    }
    assert.match(bridge, /localApi\(/);
    assert.match(bridge, /type: "BYNEX_API"/);
});

test('manifest has Tailscale host permission and no module type', () => {
    assert.ok(manifest.host_permissions.includes('https://desktop-rbesf9t.tail542c4c.ts.net/*'));
    assert.ok(manifest.host_permissions.includes('https://bynex.io/*'));
    assert.equal(manifest.content_scripts[0].type, undefined);
    assert.deepEqual(manifest.content_scripts[0].js, [
        'history-journal-classic.js',
        'wallet-bridge.js',
    ]);
});

function resolveApiUrl(apiUrl, path) {
    const base = new URL(apiUrl);
    if (!base.pathname.endsWith('/api/wallet-balance')) throw new Error('invalid apiUrl');
    base.pathname = base.pathname.replace(/\/api\/wallet-balance$/, path);
    base.search = '';
    base.hash = '';
    return base.toString();
}

test('resolveApiUrl builds allowed routes only from stored apiUrl', () => {
    const api = 'https://desktop-rbesf9t.tail542c4c.ts.net/api/wallet-balance';
    assert.equal(
        resolveApiUrl(api, '/api/wallet-extended'),
        'https://desktop-rbesf9t.tail542c4c.ts.net/api/wallet-extended'
    );
    assert.throws(() => resolveApiUrl('https://evil.example/steal', '/api/wallet-extended'));
});

test('service worker fetches, validates and caches server-managed Bridge settings', () => {
    assert.match(sw, /\/api\/bridge-config/);
    assert.match(sw, /validateBridgeConfig/);
    assert.match(sw, /chrome\.storage\.local\.set\(\{ bridgeConfig: payload \}\)/);
    assert.match(sw, /CONFIG_ALARM/);
    assert.match(bridge, /BYNEX_CONFIG_UPDATED/);
    assert.match(bridge, /instance\.config\.orders_interval_ms/);
});
