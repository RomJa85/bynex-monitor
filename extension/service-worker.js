"use strict";

const RELOAD_ALARM = "bynex-wallet-reload";
const COMMAND_ALARM = "bynex-bridge-command-channel";
const DEFAULT_RELOAD_INTERVAL_MINUTES = 10;
const WALLET_URL_PATTERN = "https://bynex.io/trading/ru/wallets*";

const BRIDGE_SETTING_RANGES = {
    mutation_debounce_ms: [50, 2000],
    session_activity_base_ms: [10000, 300000],
    session_activity_random_ms: [0, 60000],
    dom_retry_ms: [250, 5000],
    dom_retry_limit: [5, 180],
    connection_heartbeat_ms: [5000, 120000],
    extended_balances_interval_ms: [15000, 600000],
    orders_interval_ms: [5000, 120000],
    order_history_days: [1, 30],
    order_history_page_size: [10, 100],
    reload_interval_minutes: [1, 120]
};

async function getSettings() {
    return await chrome.storage.local.get({
        enabled: false,
        apiUrl: "",
        bridgeConfig: null
    });
}

function resolveApiUrl(apiUrl, path) {
    const base = new URL(apiUrl);
    if (!base.pathname.endsWith("/api/wallet-balance")) {
        throw new Error("invalid apiUrl");
    }
    base.pathname = base.pathname.replace(/\/api\/wallet-balance$/, path);
    base.search = "";
    base.hash = "";
    return base.toString();
}

function validateBridgeConfig(payload) {
    if (!payload || !Number.isInteger(payload.revision) || !payload.settings ||
        typeof payload.settings !== "object" || Array.isArray(payload.settings)) {
        throw new Error("Некорректный формат конфигурации Bridge");
    }
    const result = {};
    for (const [key, range] of Object.entries(BRIDGE_SETTING_RANGES)) {
        const value = payload.settings[key];
        if (!Number.isInteger(value) || value < range[0] || value > range[1]) {
            throw new Error("Недопустимое значение настройки Bridge: " + key);
        }
        result[key] = value;
    }
    if (result.session_activity_base_ms + result.session_activity_random_ms > 360000) {
        throw new Error("Суммарный интервал активности сессии превышает допустимый предел");
    }
    return { revision: payload.revision, settings: result, receivedAt: Date.now() };
}

async function applyBridgeConfig(payload) {
    const validated = validateBridgeConfig(payload);
    const current = await getSettings();
    if (!current.enabled) return false;
    if (!current.bridgeConfig || validated.revision > current.bridgeConfig.revision) {
        await chrome.storage.local.set({ bridgeConfig: validated });
        return true;
    }
    return false;
}

async function ensureReloadAlarm(configuredMinutes) {
    const settings = await getSettings();
    if (!settings.enabled) {
        await chrome.alarms.clear(RELOAD_ALARM);
        return;
    }

    const minutes = Number.isInteger(configuredMinutes)
        ? configuredMinutes
        : settings.bridgeConfig?.settings?.reload_interval_minutes ?? DEFAULT_RELOAD_INTERVAL_MINUTES;
    const existing = await chrome.alarms.get(RELOAD_ALARM);
    if (!existing || existing.periodInMinutes !== minutes) {
        await chrome.alarms.clear(RELOAD_ALARM);
        chrome.alarms.create(RELOAD_ALARM, {
            delayInMinutes: minutes,
            periodInMinutes: minutes
        });
    }
}

let commandSocket = null;
let commandSocketGeneration = 0;
let commandReconnectTimer = null;
let commandReconnectDelayMs = 1000;
let commandHeartbeatTimer = null;
// Не допускаем параллельного исполнения одной команды в одном Service Worker.
const commandExecutions = new Map();

function socketEnvelope(type, payload = {}) {
    return {
        protocol: "1.0",
        message_id: crypto.randomUUID(),
        type,
        sent_at: new Date().toISOString(),
        payload
    };
}

function closeCommandSocket() {
    commandSocketGeneration += 1;
    if (commandReconnectTimer !== null) clearTimeout(commandReconnectTimer);
    if (commandHeartbeatTimer !== null) clearInterval(commandHeartbeatTimer);
    commandReconnectTimer = null;
    commandHeartbeatTimer = null;
    if (commandSocket) {
        try { commandSocket.close(1000, "Bridge disabled or reconfigured"); } catch {}
    }
    commandSocket = null;
}

function scheduleCommandReconnect() {
    if (commandReconnectTimer !== null) clearTimeout(commandReconnectTimer);
    const jitter = Math.floor(Math.random() * Math.max(250, commandReconnectDelayMs * 0.25));
    const delay = Math.min(30000, commandReconnectDelayMs + jitter);
    commandReconnectDelayMs = Math.min(30000, commandReconnectDelayMs * 2);
    commandReconnectTimer = setTimeout(() => {
        commandReconnectTimer = null;
        ensureCommandSocket();
    }, delay);
}

async function sendCommandSocketMessage(type, payload = {}) {
    if (!commandSocket || commandSocket.readyState !== WebSocket.OPEN) return false;
    try {
        commandSocket.send(JSON.stringify(socketEnvelope(type, payload)));
        return true;
    } catch {
        return false;
    }
}

async function cacheCommandResult(commandId, result) {
    const stored = await chrome.storage.local.get({ bridgeCommandResults: {} });
    const cache = stored.bridgeCommandResults && typeof stored.bridgeCommandResults === "object"
        ? stored.bridgeCommandResults : {};
    cache[commandId] = { result, savedAt: Date.now() };
    const entries = Object.entries(cache).sort((a, b) => b[1].savedAt - a[1].savedAt).slice(0, 100);
    await chrome.storage.local.set({ bridgeCommandResults: Object.fromEntries(entries) });
}


async function executeBridgeCommandOnce(command) {
    const validCancel = command?.command_type === "orders.cancel" &&
        command.params && typeof command.params === "object" &&
        command.params.exchange_name === "Bynex" &&
        typeof command.params.order_id === "string" &&
        /^\d{1,80}$/.test(command.params.order_id) &&
        ["manual", "monitor_event", "arbitrage"].includes(command.params.source);
    const validBalance = command?.command_type === "orders.balance" &&
        command.params && typeof command.params === "object" &&
        /^[A-Z0-9]{2,12}-[A-Z0-9]{2,12}$/.test(command.params.pair) &&
        ["manual", "arbitrage"].includes(command.params.source);
    const validPlace = command?.command_type === "orders.place" &&
        command.params && typeof command.params === "object" &&
        command.params.exchange_name === "Bynex" &&
        command.params.request_id === command.command_id &&
        /^[A-Z0-9]{2,12}-[A-Z0-9]{2,12}$/.test(command.params.pair) &&
        ["BUY", "SELL"].includes(command.params.side) &&
        ["manual", "server_trigger"].includes(command.params.source) &&
        typeof command.params.price === "string" &&
        typeof command.params.base_amount === "string" &&
        typeof command.params.amount_currency === "string" &&
        typeof command.params.taker_fee === "string" &&
        typeof command.params.min_base_amount === "string" &&
        Number.isInteger(command.params.price_decimals);
    let validationError = null;
    if (!command || typeof command.command_id !== "string" ||
        command.command_id.length === 0 || command.command_id.length > 128 ||
        !Number.isInteger(command.seq)) {
        validationError = "invalid_command_envelope";
    } else if (!["diagnostics.ping", "orders.cancel", "orders.balance", "orders.place"].includes(command.command_type)) {
        validationError = "unsupported_command_type";
    } else if (command.command_type === "orders.cancel" && !validCancel) {
        validationError = command.params && !["manual", "monitor_event", "arbitrage"].includes(command.params.source)
            ? "invalid_orders_cancel_source" : "invalid_orders_cancel_parameters";
    } else if (command.command_type === "orders.balance" && !validBalance) {
        validationError = command.params && !["manual", "arbitrage"].includes(command.params.source)
            ? "invalid_orders_balance_source" : "invalid_orders_balance_parameters";
    } else if (command.command_type === "orders.place" && !validPlace) {
        validationError = command.params && !["manual", "server_trigger"].includes(command.params.source)
            ? "invalid_orders_place_source" : "invalid_orders_place_parameters";
    } else if (command.command_type === "diagnostics.ping" &&
        command.params && Object.keys(command.params).length !== 0) {
        validationError = "invalid_diagnostics_ping_command";
    }
    if (validationError) {
        if (typeof command?.command_id === "string" &&
            command.command_id.length > 0 && command.command_id.length <= 128) {
            await sendCommandSocketMessage("ack", {
                command_id: command.command_id,
                status: "rejected",
                reason: validationError + " [stage: validate_command]",
                diagnostic_stage: "validate_command"
            });
        }
        return;
    }

    if (!command.expires_at || Date.parse(command.expires_at) <= Date.now()) {
        await sendCommandSocketMessage("ack", {
            command_id: command.command_id, status: "rejected",
            reason: "expired [stage: validate_expiration]",
            diagnostic_stage: "validate_expiration"
        });
        return;
    }

    const cursor = await chrome.storage.local.get({ bridgeLastSeq: 0 });
    await chrome.storage.local.set({
        bridgeLastSeq: Math.max(cursor.bridgeLastSeq || 0, command.seq)
    });

    const stored = await chrome.storage.local.get({ bridgeCommandResults: {} });
    const cached = stored.bridgeCommandResults?.[command.command_id]?.result;

    if (cached) {
        await sendCommandSocketMessage("ack", {
            command_id: command.command_id, status: "received"
        });
        await sendCommandSocketMessage("result", cached);
        return;
    }

    const markerKey = "bridgeCommandInFlight:" + command.command_id;
    const previousMarker = await chrome.storage.local.get({ [markerKey]: null });
    if (["orders.cancel", "orders.place"].includes(command.command_type) && previousMarker[markerKey]) {
        // A non-idempotent trading request may have reached BYNEX before the
        // worker stopped. Never repeat it when its outcome is not durable.
        const uncertainResult = {
            command_id: command.command_id,
            status: "failed",
            completed_at: new Date().toISOString(),
            error: "execution_outcome_unknown",
            diagnostic_stage: "service_worker_restart_recovery",
            worker_stage: "service_worker_restart_recovery",
            result: {
                outcome: "uncertain",
                reason: "execution_outcome_unknown",
                diagnostics: {
                    diagnostic_stage: "service_worker_restart_recovery",
                    worker_stage: "service_worker_restart_recovery",
                    details: "Durable in-flight marker exists; command was not repeated."
                }
            }
        };
        await cacheCommandResult(command.command_id, uncertainResult);
        await sendCommandSocketMessage("result", uncertainResult);
        return;
    }

    // This durable marker is written before the command reaches the wallet tab.
    await chrome.storage.local.set({
        [markerKey]: {
            command_id: command.command_id,
            command_type: command.command_type,
            seq: command.seq,
            started_at: new Date().toISOString()
        }
    });

    await sendCommandSocketMessage("ack", {
        command_id: command.command_id, status: "received"
    });
    await sendCommandSocketMessage("command_status", {
        command_id: command.command_id, status: "running"
    });

    let result;
    let workerStage = "find_wallet_tab";
    let walletCommandDispatched = false;
    let walletResponseReceived = false;

    try {
        const tabs = await chrome.tabs.query({ url: WALLET_URL_PATTERN });
        const walletTab = tabs
            .filter(tab => Number.isInteger(tab.id))
            .sort((a, b) => (b.lastAccessed || 0) - (a.lastAccessed || 0))[0];

        if (!walletTab?.id) {
            throw new Error("wallet_page_missing");
        }

        workerStage = "dispatch_wallet_command";
        walletCommandDispatched = true;
        const response = await chrome.tabs.sendMessage(walletTab.id, {
            type: "BYNEX_COMMAND",
            command
        });
        walletResponseReceived = true;
        workerStage = "process_wallet_response";

        if (!response || response.ok !== true) {
            result = {
                command_id: command.command_id,
                status: "failed",
                completed_at: new Date().toISOString(),
                error: response?.error || "bridge_command_failed",
                diagnostic_stage: response?.diagnostic_stage || "wallet_command_rejected",
                worker_stage: workerStage,
                result: {
                    outcome: "rejected",
                    reason: response?.error || "bridge_command_failed",
                    diagnostics: {
                        diagnostic_stage: response?.diagnostic_stage || "wallet_command_rejected",
                        worker_stage: workerStage
                    }
                }
            };
        } else {
            result = {
                command_id: command.command_id,
                status: "succeeded",
                started_at: response.started_at || new Date().toISOString(),
                completed_at: new Date().toISOString(),
                duration_ms: response.duration_ms || 0,
                diagnostic_stage: response.diagnostic_stage || null,
                worker_stage: workerStage,
                result: {
                    ...(response.result || {}),
                    diagnostics: {
                        diagnostic_stage: response.diagnostic_stage || null,
                        worker_stage: workerStage
                    }
                }
            };
        }
    } catch (error) {
        const errorText = String(error?.message || error).slice(0, 500);
        const errorIsUncertain = ["orders.place", "orders.cancel"].includes(command.command_type) &&
            walletCommandDispatched && walletResponseReceived !== true;
        result = {
            command_id: command.command_id,
            status: "failed",
            completed_at: new Date().toISOString(),
            error: errorIsUncertain ? "execution_outcome_unknown" : errorText,
            diagnostic_stage: workerStage,
            worker_stage: workerStage,
            result: {
                outcome: errorIsUncertain ? "uncertain" : "rejected",
                reason: errorIsUncertain ? "execution_outcome_unknown" : errorText,
                diagnostics: {
                    diagnostic_stage: workerStage,
                    worker_stage: workerStage,
                    details: errorText
                }
            }
        };
    }

    try {
        await cacheCommandResult(command.command_id, result);
    } finally {
        try {
            await chrome.storage.local.remove(markerKey);
        } catch (error) {
            console.warn(
                "[BYNEX Monitor Bridge] Не удалось удалить маркер выполнения команды:",
                error
            );
        }
    }

    await sendCommandSocketMessage("result", result);
}

function executeBridgeCommand(command) {
    const commandId = command?.command_id;

    if (typeof commandId !== "string" ||
        commandId.length === 0 || commandId.length > 128) {
        return Promise.resolve();
    }

    const existing = commandExecutions.get(commandId);
    if (existing) return existing;

    const execution = executeBridgeCommandOnce(command);
    commandExecutions.set(commandId, execution);

    execution.then(
        () => {
            if (commandExecutions.get(commandId) === execution) {
                commandExecutions.delete(commandId);
            }
        },
        () => {
            if (commandExecutions.get(commandId) === execution) {
                commandExecutions.delete(commandId);
            }
        }
    );

    return execution;
}

async function handleCommandSocketMessage(event, generation) {
    if (generation !== commandSocketGeneration) return;
    let message;
    try { message = JSON.parse(event.data); } catch { return; }
    if (!message || message.protocol !== "1.0" || !message.payload) return;

    if (message.type === "welcome") {
        commandReconnectDelayMs = 1000;
        if (commandHeartbeatTimer !== null) clearInterval(commandHeartbeatTimer);
        const interval = Math.max(10, Math.min(25,
            Number(message.payload.heartbeat_interval_sec) || 20));
        commandHeartbeatTimer = setInterval(() => {
            sendCommandSocketMessage("ping", { client_time: new Date().toISOString() });
        }, interval * 1000);
        await chrome.storage.local.set({
            bridgeChannelStatus: {
                status: "connected",
                connectedAt: new Date().toISOString(),
                connectionId: message.payload.connection_id || null,
                lastError: null
            }
        });
        const state = await chrome.storage.local.get({
            bridgeLastSeq: 0,
            bridgeCommandResults: {}
        });
        const results = Object.values(state.bridgeCommandResults || {})
            .map(item => item && item.result)
            .filter(item => item && typeof item.command_id === "string");
        await sendCommandSocketMessage("sync", {
            last_seq: state.bridgeLastSeq || 0,
            results: results.slice(0, 100)
        });
        return;
    }
    if (message.type === "bridge_config") {
        try {
            await applyBridgeConfig(message.payload);
        } catch (error) {
            console.warn("[BYNEX Monitor Bridge] Не удалось применить конфигурацию, полученную по WebSocket:", error.message);
        }
        return;
    }
    if (message.type === "command") {
        executeBridgeCommand(message.payload);
        return;
    }
    if (message.type === "server_ack" && message.payload.stored === true &&
        typeof message.payload.command_id === "string") {
        const stored = await chrome.storage.local.get({ bridgeCommandResults: {} });
        const cache = stored.bridgeCommandResults || {};
        delete cache[message.payload.command_id];
        await chrome.storage.local.set({ bridgeCommandResults: cache });
        await chrome.storage.local.remove(
            "bridgeCommandInFlight:" + message.payload.command_id
        );
        return;
    }
    if (message.type === "ping") {
        sendCommandSocketMessage("pong", { server_time: message.sent_at });
        return;
    }
    if (message.type === "sync_result") {
        const seq = Number(message.payload.last_seq);
        if (Number.isInteger(seq) && seq >= 0) {
            const state = await chrome.storage.local.get({ bridgeLastSeq: 0 });
            await chrome.storage.local.set({
                bridgeLastSeq: Math.max(state.bridgeLastSeq || 0, seq)
            });
        }
    }
}

async function ensureCommandSocket() {
    const settings = await getSettings();
    if (!settings.enabled || !settings.apiUrl) {
        closeCommandSocket();
        await chrome.alarms.clear(COMMAND_ALARM);
        await chrome.storage.local.set({ bridgeChannelStatus: { status: "disabled" } });
        return false;
    }
    await chrome.alarms.create(COMMAND_ALARM, { periodInMinutes: 0.5 });
    if (commandSocket && (commandSocket.readyState === WebSocket.OPEN ||
        commandSocket.readyState === WebSocket.CONNECTING)) return true;

    const generation = ++commandSocketGeneration;
    try {
        const ticketUrl = resolveApiUrl(settings.apiUrl, "/api/bridge-session");
        const ticketResponse = await fetch(ticketUrl, {
            method: "POST",
            headers: { "Accept": "application/json" },
            cache: "no-store",
            credentials: "omit"
        });
        if (!ticketResponse.ok) throw new Error("ticket HTTP " + ticketResponse.status);
        const ticketPayload = await ticketResponse.json();
        if (generation !== commandSocketGeneration) return false;
        if (typeof ticketPayload.ticket !== "string") throw new Error("invalid Bridge ticket");

        const stored = await chrome.storage.local.get({ bridgeId: "" });
        const bridgeId = stored.bridgeId || crypto.randomUUID();
        if (!stored.bridgeId) await chrome.storage.local.set({ bridgeId });

        const wsUrl = new URL(resolveApiUrl(settings.apiUrl, "/api/bridge-ws"));
        wsUrl.protocol = wsUrl.protocol === "https:" ? "wss:" : "ws:";
        const socket = new WebSocket(wsUrl.toString());
        commandSocket = socket;
        await chrome.storage.local.set({
            bridgeChannelStatus: { status: "connecting", lastError: null }
        });

        socket.onopen = () => {
            if (generation !== commandSocketGeneration) {
                socket.close();
                return;
            }
            socket.send(JSON.stringify(socketEnvelope("hello", {
                ticket: ticketPayload.ticket,
                bridge_id: bridgeId,
                extension_version: chrome.runtime.getManifest().version,
                supported_protocol: ["1.0"]
            })));
        };
        socket.onmessage = event => handleCommandSocketMessage(event, generation);
        socket.onerror = () => {
            chrome.storage.local.set({
                bridgeChannelStatus: { status: "error", lastError: "WebSocket connection error" }
            });
        };
        socket.onclose = () => {
            if (generation !== commandSocketGeneration) return;
            commandSocket = null;
            if (commandHeartbeatTimer !== null) clearInterval(commandHeartbeatTimer);
            commandHeartbeatTimer = null;
            chrome.storage.local.set({
                bridgeChannelStatus: { status: "disconnected", lastContactAt: new Date().toISOString() }
            });
            scheduleCommandReconnect();
        };
        return true;
    } catch (error) {
        if (generation === commandSocketGeneration) {
            await chrome.storage.local.set({
                bridgeChannelStatus: { status: "error", lastError: String(error?.message || error).slice(0, 300) }
            });
            scheduleCommandReconnect();
        }
        return false;
    }
}

async function notifyWalletTabs(command) {
    const tabs = await chrome.tabs.query({ url: WALLET_URL_PATTERN });
    for (const tab of tabs) {
        if (!tab.id) continue;
        try {
            await chrome.tabs.sendMessage(tab.id, { type: command });
        } catch {
            // Вкладка могла ещё не завершить загрузку или уже закрыться.
        }
    }
}

chrome.runtime.onInstalled.addListener(async () => {
    await chrome.storage.local.get(null).then(async settings => {
        if (typeof settings.enabled !== "boolean") {
            await chrome.storage.local.set({ enabled: false, apiUrl: "", bridgeConfig: null });
        }
    });
    await ensureReloadAlarm();
    await ensureCommandSocket();
});

chrome.runtime.onStartup.addListener(async () => {
    await ensureReloadAlarm();
    await ensureCommandSocket();
});

chrome.storage.onChanged.addListener((changes, areaName) => {
    if (areaName !== "local") return;
    if (!changes.enabled && !changes.apiUrl && !changes.bridgeConfig) return;

    if (changes.enabled || changes.apiUrl) {
        ensureReloadAlarm();
        getSettings().then(settings => {
            if (!settings.enabled) {
                closeCommandSocket();
                chrome.alarms.clear(COMMAND_ALARM);
                chrome.storage.local.set({ bridgeConfig: null });
            }
            notifyWalletTabs(settings.enabled ? "BYNEX_START" : "BYNEX_STOP");
            ensureCommandSocket();
        });
        return;
    }

    if (changes.bridgeConfig) {
        ensureReloadAlarm();
        notifyWalletTabs("BYNEX_CONFIG_UPDATED");
    }
});

chrome.alarms.onAlarm.addListener(async alarm => {
    if (alarm.name === COMMAND_ALARM) {
        await ensureCommandSocket();
        return;
    }
    if (alarm.name !== RELOAD_ALARM) return;

    const { enabled } = await getSettings();
    if (!enabled) {
        await chrome.alarms.clear(RELOAD_ALARM);
        return;
    }

    const tabs = await chrome.tabs.query({ url: WALLET_URL_PATTERN });
    const walletTab = tabs
        .filter(tab => Number.isInteger(tab.id))
        .sort((a, b) => (b.lastAccessed || 0) - (a.lastAccessed || 0))[0];

    if (walletTab?.id) {
        try {
            await chrome.tabs.reload(walletTab.id);
        } catch (error) {
            console.warn("[BYNEX Monitor] Не удалось перезагрузить вкладку:", error);
        }
    }
});

chrome.runtime.onMessage.addListener((message, sender, sendResponse) => {
    if (message?.type === "BYNEX_GET_SETTINGS") {
        getSettings().then(sendResponse);
        return true;
    }

    if (message?.type === "BYNEX_GET_STATUS") {
        Promise.all([
            getSettings(),
            chrome.alarms.get(RELOAD_ALARM)
        ]).then(([settings, alarm]) => {
            sendResponse({
                ...settings,
                reloadIntervalMinutes: settings.bridgeConfig?.settings?.reload_interval_minutes ?? DEFAULT_RELOAD_INTERVAL_MINUTES,
                nextReload: alarm?.scheduledTime ?? null
            });
        });
        return true;
    }
});

const ALLOWED_API_PATHS = new Set([
    "/api/wallet-balance",
    "/api/wallet-assets",
    "/api/wallet-extended",
    "/api/external-transfers",
    "/api/bynex-connection",
    "/api/orders/snapshot",
    "/api/orders/transactions",
    "/api/orders/history",
    "/api/arbitrage/active-order",
    "/api/arbitrage/poll-diagnostics"
]);

async function proxyLocalApi(path, body) {
    const settings = await getSettings();
    if (!settings.enabled) {
        return { ok: false, error: "disabled" };
    }
    if (!ALLOWED_API_PATHS.has(path)) {
        return { ok: false, error: "path not allowed" };
    }
    if (!settings.apiUrl) {
        return { ok: false, error: "apiUrl missing" };
    }
    let url;
    try {
        url = resolveApiUrl(settings.apiUrl, path);
    } catch (e) {
        return { ok: false, error: e.message };
    }
    try {
        const response = await fetch(url, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(body == null ? {} : body),
            cache: "no-store",
            credentials: "omit"
        });
        let payload = null;
        try {
            payload = await response.json();
        } catch {
            payload = null;
        }
        return { ok: response.ok, status: response.status, body: payload };
    } catch (e) {
        return { ok: false, error: e.message || "network" };
    }
}

chrome.runtime.onMessage.addListener((message, sender, sendResponse) => {
    if (!message || message.type !== "BYNEX_API") return;
    if (!sender || !sender.tab || !sender.tab.url || !sender.tab.url.startsWith("https://bynex.io/")) {
        sendResponse({ ok: false, error: "origin" });
        return;
    }
    proxyLocalApi(message.path, message.body).then(sendResponse);
    return true;
});
