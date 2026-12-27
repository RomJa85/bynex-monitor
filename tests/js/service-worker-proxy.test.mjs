import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { runInNewContext } from 'node:vm';

const sw = readFileSync(new URL('../../extension/service-worker.js', import.meta.url), 'utf8');
const bridge = readFileSync(new URL('../../extension/wallet-bridge.js', import.meta.url), 'utf8');
const manifest = JSON.parse(readFileSync(new URL('../../extension/manifest.json', import.meta.url), 'utf8'));
const historyJournal = readFileSync(new URL('../../extension/history-journal-classic.js', import.meta.url), 'utf8');

const ALLOWED = [
    "/api/wallet-balance",
    "/api/wallet-assets",
    "/api/wallet-extended",
    "/api/bynex-connection",
    "/api/orders/snapshot",
    "/api/orders/transactions",
    "/api/orders/history",
    "/api/arbitrage/active-order",
    "/api/arbitrage/poll-diagnostics",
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

test('service worker receives and caches server-managed Bridge settings over WebSocket', () => {
    assert.doesNotMatch(sw, /\/api\/bridge-config|CONFIG_ALARM|config_poll_interval_ms|refreshBridgeConfig/);
    assert.match(sw, /validateBridgeConfig/);
    assert.match(sw, /type === "bridge_config"/);
    assert.match(sw, /chrome\.storage\.local\.set\(\{ bridgeConfig: validated \}\)/);
    assert.match(bridge, /BYNEX_CONFIG_UPDATED/);
    assert.match(bridge, /instance\.config\.orders_interval_ms/);
});

function createServiceWorkerHarness({ storedConfig, enabled = true }) {
    const stored = {
        enabled,
        apiUrl: 'https://monitor.example/api/wallet-balance',
        bridgeConfig: storedConfig
    };

    const chrome = {
        storage: {
            local: {
                async get(defaults) {
                    return { ...defaults, ...stored };
                },
                async set(values) {
                    Object.assign(stored, values);
                },
            },
            onChanged: {
                addListener() {},
            },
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
        fetch: async () => {
            throw new Error("Unexpected HTTP config polling");
        },
        setTimeout: () => 1,
        clearTimeout() {},
        setInterval: () => 1,
        clearInterval() {},
        crypto: {
            randomUUID: () => "test-uuid",
        },
        WebSocket: {
            OPEN: 1,
            CONNECTING: 0,
        },
        URL,
        Date,
        Number,
        Object,
        Array,
        Set,
        Error,
        Promise,
        JSON,
        console: {
            warn() {},
            info() {},
            error() {},
        },
    };

    runInNewContext(
        sw + '\nglobalThis.__applyBridgeConfig = applyBridgeConfig;',
        context
    );

    return {
        apply: context.__applyBridgeConfig,
        stored,
    };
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
    order_history_days: 7,
    order_history_page_size: 50,
    reload_interval_minutes: 10,
};

test('new WebSocket config revision is applied without an HTTP request', async () => {
    const harness = createServiceWorkerHarness({
        storedConfig: {
            revision: 7,
            settings: validBridgeSettings,
        },
    });

    const applied = await harness.apply({
        revision: 8,
        settings: {
            ...validBridgeSettings,
            session_activity_base_ms: 65000,
        },
    });

    assert.equal(applied, true);
    assert.equal(harness.stored.bridgeConfig.revision, 8);
    assert.equal(
        harness.stored.bridgeConfig.settings.session_activity_base_ms,
        65000
    );
});

test('older WebSocket config revision cannot overwrite cached settings', async () => {
    const current = {
        revision: 9,
        settings: validBridgeSettings,
        receivedAt: 456,
    };

    const harness = createServiceWorkerHarness({
        storedConfig: current,
    });

    const applied = await harness.apply({
        revision: 8,
        settings: validBridgeSettings,
    });

    assert.equal(applied, false);
    assert.equal(harness.stored.bridgeConfig, current);
});

test('WebSocket config push is ignored while Bridge is disabled', async () => {
    const harness = createServiceWorkerHarness({
        storedConfig: null,
        enabled: false,
    });

    const applied = await harness.apply({
        revision: 10,
        settings: validBridgeSettings,
    });

    assert.equal(applied, false);
    assert.equal(harness.stored.bridgeConfig, null);
});

test('Bridge command channel uses WebSocket push and a fixed diagnostic allowlist', () => {
    assert.match(sw, /new WebSocket\(/);
    assert.match(sw, /\/api\/bridge-session/);
    assert.match(sw, /\/api\/bridge-ws/);
    assert.match(sw, /diagnostics\.ping/);
    assert.match(bridge, /BYNEX_COMMAND/);
    assert.match(bridge, /command_not_allowed/);
});
function createDeferred() {
    let resolve;
    let reject;

    const promise = new Promise((res, rej) => {
        resolve = res;
        reject = rej;
    });

    return { promise, resolve, reject };
}

test('wallet bridge source contains in-flight and completed command deduplication', () => {
    assert.match(bridge, /commandExecutions\s*=\s*new Map/);
    assert.match(bridge, /commandResults\s*=\s*new Map/);
    assert.match(bridge, /MAX_COMMAND_RESULTS/);
});

function createWalletBridgeRuntimeHarness() {
    let messageHandler = null;
    let querySelectorCalls = 0;

    const chrome = {
        runtime: {
            id: 'bynex-monitor-test-extension',
            onMessage: {
                addListener(handler) {
                    messageHandler = handler;
                },
            },
        },
        storage: {
            local: {
                async get() {
                    return { enabled: false };
                },
            },
        },
    };

    const document = {
        readyState: 'complete',
        querySelector() {
            querySelectorCalls += 1;
            return null;
        },
    };

    const window = {};

    const context = {
        chrome,
        document,
        window,
        performance: {
            now: () => 100,
        },
        console: {
            info() {},
            warn() {},
            error() {},
            log() {},
        },
        setTimeout,
        clearTimeout,
        setInterval,
        clearInterval,
    };

    // Загружаем реальный модуль журнала в общий VM-контекст.
    runInNewContext(historyJournal, context);

    assert.equal(
        typeof context.BynexHistoryJournal?.createHistoryJournal,
        'function',
        'history journal must expose createHistoryJournal'
    );

    // Запускаем настоящий Content Script в том же контексте.
    runInNewContext(bridge, context);

    assert.equal(
        typeof messageHandler,
        'function',
        'wallet bridge must register its runtime message handler'
    );

    return {
        get querySelectorCalls() {
            return querySelectorCalls;
        },

        dispatch(command, senderId = chrome.runtime.id) {
            return new Promise((resolve, reject) => {
                try {
                    const keepChannelOpen = messageHandler(
                        {
                            type: 'BYNEX_COMMAND',
                            command,
                        },
                        { id: senderId },
                        resolve
                    );

                    if (
                        keepChannelOpen !== true &&
                        senderId === chrome.runtime.id
                    ) {
                        reject(
                            new Error(
                                'Command handler did not keep the response channel open'
                            )
                        );
                    }
                } catch (error) {
                    reject(error);
                }
            });
        },
    };
}

function createDiagnosticCommand(commandId) {
    return {
        command_id: commandId,
        command_type: 'diagnostics.ping',
        params: {},
        expires_at: new Date(Date.now() + 60_000).toISOString(),
    };
}

test('real wallet bridge deduplicates parallel commands', async () => {
    const harness = createWalletBridgeRuntimeHarness();
    const command = createDiagnosticCommand('parallel-real-001');

    const first = harness.dispatch(command);
    const second = harness.dispatch(command);

    const [firstResult, secondResult] = await Promise.all([first, second]);

    assert.equal(firstResult.ok, true);
    assert.equal(secondResult.ok, true);
    assert.equal(firstResult.result.page_present, true);
    assert.equal(secondResult.result.page_present, true);

    // diagnostics.ping queries two DOM elements.
    // Two queries total mean executeBridgeCommandOnce ran only once.
    assert.equal(harness.querySelectorCalls, 2);
});

test('real wallet bridge replays completed result without re-execution', async () => {
    const harness = createWalletBridgeRuntimeHarness();
    const command = createDiagnosticCommand('replay-real-001');

    const firstResult = await harness.dispatch(command);

    assert.equal(firstResult.ok, true);
    assert.equal(harness.querySelectorCalls, 2);

    const replayResult = await harness.dispatch(command);

    assert.equal(replayResult.ok, true);
    assert.equal(replayResult.result.checked_at, firstResult.result.checked_at);
    assert.equal(harness.querySelectorCalls, 2);
});

test('real wallet bridge evicts oldest result after 100 cached commands', async () => {
    const harness = createWalletBridgeRuntimeHarness();

    for (let i = 0; i < 101; i += 1) {
        const result = await harness.dispatch(
            createDiagnosticCommand(`cache-real-${i}`)
        );

        assert.equal(result.ok, true);
    }

    assert.equal(harness.querySelectorCalls, 202);

    // The first result has been evicted from the 100-entry cache.
    await harness.dispatch(createDiagnosticCommand('cache-real-0'));

    assert.equal(harness.querySelectorCalls, 204);
});

test('real wallet bridge rejects messages from another extension', async () => {
    const harness = createWalletBridgeRuntimeHarness();

    const result = await harness.dispatch(
        createDiagnosticCommand('foreign-sender-001'),
        'another-extension-id'
    );

    assert.equal(result.ok, false);
    assert.equal(result.error, 'sender_not_allowed');
    assert.equal(harness.querySelectorCalls, 0);
});

test('real wallet bridge rejects unsupported command types', async () => {
    const harness = createWalletBridgeRuntimeHarness();

    const result = await harness.dispatch({
        ...createDiagnosticCommand('unsupported-real-001'),
        command_type: 'orders.cancel',
    });

    assert.equal(result.ok, false);
    assert.equal(result.error, 'command_not_allowed');
    assert.equal(harness.querySelectorCalls, 0);
});

function createServiceWorkerRuntimeHarness({
    storageState = {},
    sendTabMessage = async () => ({
        ok: true,
        started_at: new Date().toISOString(),
        duration_ms: 1,
        result: { page_present: true }
    }),
} = {}) {
    const listeners = {
        onInstalled: [],
        onStartup: [],
        storageChanged: [],
        alarm: [],
        runtimeMessage: [],
    };

    const sockets = [];
    const alarms = new Map();
    const timers = new Map();
    let nextTimerId = 1;

    function scheduleFakeTimer(callback, delay, interval = false) {
        const id = nextTimerId++;
        timers.set(id, { callback, delay, interval });
        return id;
    }

    function clearFakeTimer(id) {
        timers.delete(id);
    }

    const clone = value =>
        value === undefined ? undefined : structuredClone(value);

    const storage = {
        async get(keys) {
            if (keys == null) return clone(storageState);

            if (typeof keys === 'string') {
                return Object.prototype.hasOwnProperty.call(storageState, keys)
                    ? { [keys]: clone(storageState[keys]) }
                    : {};
            }

            if (Array.isArray(keys)) {
                const result = {};
                for (const key of keys) {
                    if (Object.prototype.hasOwnProperty.call(storageState, key)) {
                        result[key] = clone(storageState[key]);
                    }
                }
                return result;
            }

            const result = {};
            for (const [key, defaultValue] of Object.entries(keys)) {
                result[key] = Object.prototype.hasOwnProperty.call(storageState, key)
                    ? clone(storageState[key])
                    : clone(defaultValue);
            }
            return result;
        },

        async set(values) {
            Object.assign(storageState, clone(values));
        },

        async remove(keys) {
            for (const key of Array.isArray(keys) ? keys : [keys]) {
                delete storageState[key];
            }
        },
    };

    class FakeWebSocket {
        static CONNECTING = 0;
        static OPEN = 1;
        static CLOSING = 2;
        static CLOSED = 3;

        constructor(url) {
            this.url = url;
            this.readyState = FakeWebSocket.CONNECTING;
            this.sent = [];
            sockets.push(this);
        }

        send(data) {
            this.sent.push(JSON.parse(data));
        }

        open() {
            this.readyState = FakeWebSocket.OPEN;
            this.onopen?.();
        }

        async receive(type, payload = {}) {
            return this.onmessage?.({
                data: JSON.stringify({
                    protocol: '1.0',
                    type,
                    payload,
                    sent_at: new Date().toISOString(),
                }),
            });
        }

        close() {
            this.readyState = FakeWebSocket.CLOSED;
        }
    }

    const chrome = {
        runtime: {
            getManifest() {
                return { version: 'test' };
            },
            onInstalled: {
                addListener(fn) {
                    listeners.onInstalled.push(fn);
                },
            },
            onStartup: {
                addListener(fn) {
                    listeners.onStartup.push(fn);
                },
            },
            onMessage: {
                addListener(fn) {
                    listeners.runtimeMessage.push(fn);
                },
            },
        },

        storage: {
            local: storage,
            onChanged: {
                addListener(fn) {
                    listeners.storageChanged.push(fn);
                },
            },
        },

        alarms: {
            async get(name) {
                return alarms.get(name) || null;
            },
            async create(name, options) {
                alarms.set(name, clone(options));
            },
            async clear(name) {
                return alarms.delete(name);
            },
            onAlarm: {
                addListener(fn) {
                    listeners.alarm.push(fn);
                },
            },
        },

        tabs: {
            async query() {
                return [{
                    id: 10,
                    lastAccessed: 100,
                    url: 'https://bynex.io/trading/ru/wallets',
                }];
            },

            async sendMessage(tabId, message) {
                return sendTabMessage(tabId, message);
            },

            async reload() {},
        },
    };

    const context = {
        chrome,
        WebSocket: FakeWebSocket,
        fetch: async () => ({
            ok: true,
            status: 200,
            async json() {
                return { ticket: 'test-ticket' };
            },
        }),
        crypto: {
            randomUUID: () => `test-${Math.random().toString(16).slice(2)}`,
        },
        console: {
            info() {},
            warn() {},
            error() {},
            log() {},
        },
        URL,
        setTimeout: (callback, delay) => scheduleFakeTimer(callback, delay),
        clearTimeout: clearFakeTimer,
        setInterval: (callback, delay) => scheduleFakeTimer(callback, delay, true),
        clearInterval: clearFakeTimer,
    };

    runInNewContext(sw, context);

    return {
        storageState,
        listeners,
        sockets,
        timers,

        dispose() {
            for (const socket of sockets) socket.close();
            timers.clear();
        },

        async start() {
            assert.equal(listeners.onStartup.length, 1);

            await listeners.onStartup[0]();

            assert.equal(sockets.length, 1);

            const socket = sockets[0];
            socket.open();

            await socket.receive('welcome', {
                connection_id: 'test-connection',
                heartbeat_interval_sec: 20,
            });

            return socket;
        },
    };
}

function createRealServiceWorkerCommand(commandId, seq = 1) {
    return {
        command_id: commandId,
        command_type: 'diagnostics.ping',
        seq,
        params: {},
        expires_at: new Date(Date.now() + 60_000).toISOString(),
    };
}

function createCancelCommand(commandId, seq = 1) {
    return {
        command_id: commandId,
        command_type: 'orders.cancel',
        seq,
        params: {
            exchange_name: 'Bynex',
            order_id: '5852669117',
            source: 'manual',
        },
        expires_at: new Date(Date.now() + 60_000).toISOString(),
    };
}

function createArbitrageCancelCommand(commandId, seq = 1) {
    return {
        command_id: commandId,
        command_type: 'orders.cancel',
        seq,
        params: {
            exchange_name: 'Bynex',
            order_id: '5884520321',
            source: 'arbitrage',
        },
        expires_at: new Date(Date.now() + 60_000).toISOString(),
    };
}

function createArbitragePlacementCommand(commandId, seq = 1) {
    return {
        command_id: commandId,
        command_type: 'orders.place',
        seq,
        params: {
            request_id: commandId,
            exchange_name: 'Bynex',
            pair: 'USDT-USD',
            side: 'SELL',
            price: '1.0075',
            base_amount: '2',
            amount_currency: 'USDT',
            taker_fee: '0.0025',
            min_base_amount: '1',
            price_decimals: 5,
            source: 'server_trigger',
        },
        expires_at: new Date(Date.now() + 60_000).toISOString(),
    };
}

function createArbitrageBalanceCommand(commandId, seq = 1) {
    return {
        command_id: commandId,
        command_type: 'orders.balance',
        seq,
        params: {
            pair: 'USDT-USD',
            source: 'arbitrage',
        },
        expires_at: new Date(Date.now() + 60_000).toISOString(),
    };
}

async function waitForCondition(predicate, description) {
    for (let i = 0; i < 100; i += 1) {
        if (predicate()) return;
        await new Promise(resolve => setTimeout(resolve, 5));
    }

    assert.fail(`Timed out waiting for: ${description}`);
}

test('service worker accepts and delivers arbitrage order cancellation commands', async () => {
    const command = createArbitrageCancelCommand('sw-arbitrage-cancel-001');
    const storageState = {
        enabled: true,
        apiUrl: 'http://127.0.0.1:8000/api/wallet-balance',
    };
    let deliveredCommand = null;
    const harness = createServiceWorkerRuntimeHarness({
        storageState,
        sendTabMessage: async (_tabId, message) => {
            deliveredCommand = message.command;
            return {
                ok: true,
                started_at: new Date().toISOString(),
                duration_ms: 3,
                diagnostic_stage: 'DELETE /api/order завершён',
                result: { outcome: 'request_sent', order_id: command.params.order_id },
            };
        },
    });
    const socket = await harness.start();

    await socket.receive('command', command);
    await waitForCondition(
        () => !!storageState.bridgeCommandResults?.[command.command_id],
        'arbitrage cancel command result'
    );

    assert.equal(deliveredCommand.params.source, 'arbitrage');
    const result = storageState.bridgeCommandResults[command.command_id].result;
    assert.equal(result.status, 'succeeded');
    assert.equal(result.diagnostic_stage, 'DELETE /api/order завершён');
    assert.equal(result.result.outcome, 'request_sent');
    harness.dispose();
});

test('service worker keeps server_trigger order placement source and returns worker diagnostic stage', async () => {
    const command = createArbitragePlacementCommand('sw-arbitrage-place-001');
    const storageState = {
        enabled: true,
        apiUrl: 'http://127.0.0.1:8000/api/wallet-balance',
    };
    let deliveredCommand = null;
    const harness = createServiceWorkerRuntimeHarness({
        storageState,
        sendTabMessage: async (_tabId, message) => {
            deliveredCommand = message.command;
            return {
                ok: false,
                error: 'insufficient_quote_balance',
                diagnostic_stage: 'Проверка суммы, комиссии и доступного остатка',
            };
        },
    });
    const socket = await harness.start();

    await socket.receive('command', command);
    await waitForCondition(
        () => !!storageState.bridgeCommandResults?.[command.command_id],
        'arbitrage placement failure result'
    );

    assert.equal(deliveredCommand.params.source, 'server_trigger');
    const result = storageState.bridgeCommandResults[command.command_id].result;
    assert.equal(result.status, 'failed');
    assert.equal(result.error, 'insufficient_quote_balance');
    assert.equal(result.diagnostic_stage, 'Проверка суммы, комиссии и доступного остатка');
    assert.equal(result.worker_stage, 'process_wallet_response');
    assert.equal(result.result.outcome, 'rejected');
    assert.equal(
        result.result.diagnostics.diagnostic_stage,
        'Проверка суммы, комиссии и доступного остатка'
    );
    harness.dispose();
});

test('service worker rejects malformed command with an explicit diagnostic ACK', async () => {
    const command = createArbitrageCancelCommand('sw-invalid-cancel-001');
    command.params.source = 'unknown';
    const harness = createServiceWorkerRuntimeHarness({
        storageState: {
            enabled: true,
            apiUrl: 'http://127.0.0.1:8000/api/wallet-balance',
        },
    });
    const socket = await harness.start();

    await socket.receive('command', command);
    await waitForCondition(
        () => socket.sent.some(message =>
            message.type === 'ack' &&
            message.payload.command_id === command.command_id &&
            message.payload.status === 'rejected'
        ),
        'explicit invalid command rejection'
    );

    const rejection = socket.sent.find(message =>
        message.type === 'ack' && message.payload.command_id === command.command_id
    );
    assert.equal(rejection.payload.reason, 'invalid_orders_cancel_source [stage: validate_command]');
    assert.equal(rejection.payload.diagnostic_stage, 'validate_command');
    harness.dispose();
});

test('service worker delivers arbitrage balance checks to the wallet tab', async () => {
    const command = createArbitrageBalanceCommand('sw-arbitrage-balance-001');
    const storageState = {
        enabled: true,
        apiUrl: 'http://127.0.0.1:8000/api/wallet-balance',
    };
    let deliveredCommand = null;
    const harness = createServiceWorkerRuntimeHarness({
        storageState,
        sendTabMessage: async (_tabId, message) => {
            deliveredCommand = message.command;
            return {
                ok: true,
                started_at: new Date().toISOString(),
                duration_ms: 2,
                result: {
                    pair: 'USDT-USD',
                    available_base: '2.5',
                    available_quote: '10',
                },
            };
        },
    });
    const socket = await harness.start();

    await socket.receive('command', command);
    await waitForCondition(
        () => !!storageState.bridgeCommandResults?.[command.command_id],
        'arbitrage balance command result'
    );

    assert.equal(deliveredCommand.command_id, command.command_id);
    assert.equal(deliveredCommand.command_type, 'orders.balance');
    assert.equal(deliveredCommand.params.pair, 'USDT-USD');
    assert.equal(deliveredCommand.params.source, 'arbitrage');
    assert.equal(
        storageState.bridgeCommandResults[command.command_id].result.status,
        'succeeded'
    );
    assert.ok(socket.sent.some(message =>
        message.type === 'ack' &&
        message.payload.command_id === command.command_id &&
        message.payload.status === 'received'
    ));
    harness.dispose();
});

test('service worker does not repeat DELETE after an interrupted cancel execution', async () => {
    const command = createCancelCommand('sw-cancel-restart-001');
    const markerKey = `bridgeCommandInFlight:${command.command_id}`;
    const storageState = {
        enabled: true,
        apiUrl: 'http://127.0.0.1:8000/api/wallet-balance',
        [markerKey]: {
            command_id: command.command_id,
            command_type: 'orders.cancel',
            seq: command.seq,
            started_at: new Date().toISOString(),
        },
    };
    let tabDeliveries = 0;
    const harness = createServiceWorkerRuntimeHarness({
        storageState,
        sendTabMessage: async () => {
            tabDeliveries += 1;
            return { ok: true, result: {} };
        },
    });
    const socket = await harness.start();

    await socket.receive('command', command);
    await waitForCondition(
        () => !!storageState.bridgeCommandResults?.[command.command_id],
        'uncertain cancel result to be cached'
    );

    const result = storageState.bridgeCommandResults[command.command_id].result;
    assert.equal(tabDeliveries, 0);
    assert.equal(result.status, 'failed');
    assert.equal(result.error, 'execution_outcome_unknown');
    assert.ok(storageState[markerKey]);

    await socket.receive('server_ack', {
        command_id: command.command_id,
        stored: true,
    });
    assert.equal(storageState[markerKey], undefined);
    assert.equal(storageState.bridgeCommandResults[command.command_id], undefined);
    harness.dispose();
});

test('real service worker deduplicates parallel WebSocket commands', async () => {
    const response = createDeferred();
    let deliveryCount = 0;

    const harness = createServiceWorkerRuntimeHarness({
        storageState: {
            enabled: true,
            apiUrl: 'http://127.0.0.1:8000/api/wallet-balance',
        },
        sendTabMessage() {
            deliveryCount += 1;
            return response.promise;
        },
    });

    const socket = await harness.start();
    const command = createRealServiceWorkerCommand('sw-parallel-001');

    await socket.receive('command', command);

    await waitForCondition(
        () => deliveryCount === 1,
        'first command delivery'
    );

    await socket.receive('command', command);

    assert.equal(deliveryCount, 1);

    response.resolve({
        ok: true,
        started_at: new Date().toISOString(),
        duration_ms: 5,
        result: { page_present: true },
    });

    await waitForCondition(
        () => !!harness.storageState.bridgeCommandResults?.[command.command_id],
        'cached command result'
    );

    assert.equal(deliveryCount, 1);

    const cached = harness.storageState.bridgeCommandResults[command.command_id].result;
    assert.equal(cached.status, 'succeeded');
    harness.dispose();
});

test('real service worker replays completed result without tab redelivery', async () => {
    let deliveryCount = 0;

    const harness = createServiceWorkerRuntimeHarness({
        storageState: {
            enabled: true,
            apiUrl: 'http://127.0.0.1:8000/api/wallet-balance',
        },
        async sendTabMessage() {
            deliveryCount += 1;
            return {
                ok: true,
                started_at: '2026-12-17T10:00:00.000Z',
                duration_ms: 5,
                result: { page_present: true },
            };
        },
    });

    const socket = await harness.start();
    const command = createRealServiceWorkerCommand('sw-replay-001');

    await socket.receive('command', command);

    await waitForCondition(
        () => !!harness.storageState.bridgeCommandResults?.[command.command_id],
        'first command result'
    );

    const firstResult =
        harness.storageState.bridgeCommandResults[command.command_id].result;

    const resultCountBeforeReplay = socket.sent.filter(message =>
        message.type === 'result' &&
        message.payload.command_id === command.command_id
    ).length;

    await socket.receive('command', command);

    await waitForCondition(
        () => socket.sent.filter(message =>
            message.type === 'result' &&
            message.payload.command_id === command.command_id
        ).length > resultCountBeforeReplay,
        'replayed result after duplicate delivery'
    );

    assert.equal(deliveryCount, 1);

    const replayed = socket.sent
        .filter(message =>
            message.type === 'result' &&
            message.payload.command_id === command.command_id
        )
        .at(-1);

    assert.deepEqual(replayed.payload, firstResult);
    harness.dispose();
});

test('real service worker restart redelivers to the still-running page operation', async () => {
    const pageOperations = new Map();
    const pageDeferred = new Map();

    let deliveryCount = 0;
    let executionCount = 0;

    function sendToLivePage(tabId, message) {
        deliveryCount += 1;

        const commandId = message.command.command_id;

        if (pageOperations.has(commandId)) {
            return pageOperations.get(commandId);
        }

        executionCount += 1;

        const operation = createDeferred();
        pageDeferred.set(commandId, operation);
        pageOperations.set(commandId, operation.promise);

        return operation.promise;
    }

    const storageState = {
        enabled: true,
        apiUrl: 'http://127.0.0.1:8000/api/wallet-balance',
    };

    const firstWorker = createServiceWorkerRuntimeHarness({
        storageState,
        sendTabMessage: sendToLivePage,
    });

    const firstSocket = await firstWorker.start();
    const command = createRealServiceWorkerCommand('sw-restart-001');

    await firstSocket.receive('command', command);

    await waitForCondition(
        () => deliveryCount === 1,
        'first delivery to live page'
    );

    const markerKey = `bridgeCommandInFlight:${command.command_id}`;

    assert.ok(storageState[markerKey]);
    assert.equal(executionCount, 1);

    const secondWorker = createServiceWorkerRuntimeHarness({
        storageState,
        sendTabMessage: sendToLivePage,
    });

    const secondSocket = await secondWorker.start();

    await secondSocket.receive('command', command);

    await waitForCondition(
        () => deliveryCount === 2,
        'redelivery after service worker restart'
    );

    assert.equal(deliveryCount, 2);
    assert.equal(executionCount, 1);

    pageDeferred.get(command.command_id).resolve({
        ok: true,
        started_at: new Date().toISOString(),
        duration_ms: 1,
        result: { page_present: true },
    });

    await waitForCondition(
        () => {
            const firstResults = firstSocket.sent.filter(message =>
                message.type === 'result' &&
                message.payload.command_id === command.command_id
            ).length;
            const secondResults = secondSocket.sent.filter(message =>
                message.type === 'result' &&
                message.payload.command_id === command.command_id
            ).length;
            return firstResults === 1 && secondResults === 1 &&
                !!storageState.bridgeCommandResults?.[command.command_id] &&
                storageState[markerKey] === undefined;
        },
        'both workers to cache and report the shared page result'
    );

    assert.equal(executionCount, 1);
    assert.equal(
        storageState.bridgeCommandResults[command.command_id].result.status,
        'succeeded'
    );
    assert.equal(storageState[markerKey], undefined);

    firstWorker.dispose();
    secondWorker.dispose();
});

function createPlaceCommand(commandId, seq = 1) {
    return {
        command_id: commandId,
        command_type: 'orders.place',
        seq,
        params: {
            request_id: commandId,
            exchange_name: 'Bynex',
            pair: 'ETH-USDT',
            side: 'BUY',
            price: '1400.25',
            base_amount: '0.071',
            amount_currency: 'USDT',
            taker_fee: '0.0025',
            min_base_amount: '0.001',
            price_decimals: 2,
            source: 'manual',
        },
        expires_at: new Date(Date.now() + 60_000).toISOString(),
    };
}

test('service worker never repeats POST after an interrupted order placement', async () => {
    const command = createPlaceCommand('sw-place-restart-001');
    const markerKey = `bridgeCommandInFlight:${command.command_id}`;
    const storageState = {
        enabled: true,
        apiUrl: 'http://127.0.0.1:8000/api/wallet-balance',
        [markerKey]: {
            command_id: command.command_id,
            command_type: 'orders.place',
            seq: command.seq,
            started_at: new Date().toISOString(),
        },
    };
    let tabDeliveries = 0;
    const harness = createServiceWorkerRuntimeHarness({
        storageState,
        sendTabMessage: async () => {
            tabDeliveries += 1;
            return { ok: true, result: { outcome: 'confirmed', order_id: '123' } };
        },
    });
    const socket = await harness.start();

    await socket.receive('command', command);
    await waitForCondition(
        () => !!storageState.bridgeCommandResults?.[command.command_id],
        'uncertain placement result to be cached'
    );

    const result = storageState.bridgeCommandResults[command.command_id].result;
    assert.equal(tabDeliveries, 0);
    assert.equal(result.status, 'failed');
    assert.equal(result.error, 'execution_outcome_unknown');
    assert.ok(storageState[markerKey]);
});

test('service worker reports uncertain outcome if wallet response is lost during POST dispatch', async () => {
    const command = createPlaceCommand('sw-place-disconnect-001');
    const storageState = { enabled: true, apiUrl: 'http://127.0.0.1:8000/api/wallet-balance' };
    const harness = createServiceWorkerRuntimeHarness({
        storageState,
        sendTabMessage: async () => {
            throw new Error('The message port closed before a response was received');
        },
    });
    const socket = await harness.start();

    await socket.receive('command', command);
    await waitForCondition(
        () => !!storageState.bridgeCommandResults?.[command.command_id],
        'uncertain dispatch result to be cached'
    );

    const result = storageState.bridgeCommandResults[command.command_id].result;
    assert.equal(result.status, 'failed');
    assert.equal(result.error, 'execution_outcome_unknown');
});
