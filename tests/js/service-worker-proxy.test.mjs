import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { runInNewContext } from 'node:vm';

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


function createServiceWorkerHarness({ storedConfig, fetchResponse }) {
    const stored = {
        enabled: true,
        apiUrl: 'https://monitor.example/api/wallet-balance',
        bridgeConfig: storedConfig,
    };
    const listeners = {};
    const chrome = {
        storage: {
            local: {
                async get(defaults) { return { ...defaults, ...stored }; },
                async set(values) { Object.assign(stored, values); },
            },
            onChanged: { addListener() {} },
        },
        runtime: {
            onInstalled: { addListener() {} },
            onStartup: { addListener() {} },
            onMessage: { addListener() {} },
        },
        alarms: {
            onAlarm: { addListener() {} },
            async get() { return null; },
            async clear() {},
            create() {},
        },
        tabs: {
            async query() { return []; },
            async sendMessage() {},
            async reload() {},
        },
    };
    const context = {
        chrome,
        fetch: async () => fetchResponse,
        setTimeout: () => 1,
        clearTimeout() {},
        setInterval: () => 1,
        clearInterval() {},
        crypto: { randomUUID: () => "test-uuid" },
        WebSocket: { OPEN: 1, CONNECTING: 0 },
        URL,
        Date,
        Number,
        Object,
        Array,
        Set,
        Error,
        Promise,
        JSON,
        console: { warn() {}, info() {}, error() {} },
    };
    runInNewContext(
        sw + '\nglobalThis.__refreshBridgeConfig = refreshBridgeConfig;',
        context
    );
    return { refresh: context.__refreshBridgeConfig, stored };
}

const validBridgeSettings = {
    mutation_debounce_ms: 250,
    session_activity_base_ms: 45000,
    session_activity_random_ms: 15000,
    dom_retry_ms: 1000,
    dom_retry_limit: 60,
    connection_heartbeat_ms: 15000,
    extended_balances_interval_ms: 60000,
    orders_interval_ms: 12000,
    reload_interval_minutes: 10,
    config_poll_interval_ms: 60000,
};

test('failed config request preserves the last known good Bridge settings', async () => {
    const lastKnownGood = {
        revision: 7,
        settings: { ...validBridgeSettings, session_activity_base_ms: 50000 },
        receivedAt: 123,
    };
    const harness = createServiceWorkerHarness({
        storedConfig: lastKnownGood,
        fetchResponse: { ok: false, status: 503 },
    });

    const refreshed = await harness.refresh();

    assert.equal(refreshed, false);
    assert.deepEqual(harness.stored.bridgeConfig, lastKnownGood);
});

test('older config response cannot overwrite a newer cached revision', async () => {
    const lastKnownGood = {
        revision: 9,
        settings: { ...validBridgeSettings, session_activity_base_ms: 55000 },
        receivedAt: 456,
    };
    const harness = createServiceWorkerHarness({
        storedConfig: lastKnownGood,
        fetchResponse: {
            ok: true,
            async json() {
                return {
                    revision: 8,
                    settings: { ...validBridgeSettings, session_activity_base_ms: 45000 },
                };
            },
        },
    });

    const refreshed = await harness.refresh();

    assert.equal(refreshed, true);
    assert.deepEqual(harness.stored.bridgeConfig, lastKnownGood);
});

test('Bridge command channel uses WebSocket push and a fixed diagnostic allowlist', () => {
    assert.match(sw, /new WebSocket\(/);
    assert.match(sw, /\/api\/bridge-session/);
    assert.match(sw, /\/api\/bridge-ws/);
    assert.match(sw, /diagnostics\.ping/);
    assert.match(bridge, /BYNEX_COMMAND/);
    assert.match(bridge, /command_not_allowed/);
});
