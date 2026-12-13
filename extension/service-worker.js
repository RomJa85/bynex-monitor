"use strict";

const RELOAD_ALARM = "bynex-wallet-reload";
const CONFIG_ALARM = "bynex-bridge-config-refresh";
const COMMAND_ALARM = "bynex-bridge-command-channel";
const DEFAULT_RELOAD_INTERVAL_MINUTES = 10;
const DEFAULT_CONFIG_POLL_INTERVAL_MS = 60000;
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
    reload_interval_minutes: [1, 120],
    config_poll_interval_ms: [30000, 600000]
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

async function refreshBridgeConfig() {
    const current = await getSettings();
    if (!current.enabled || !current.apiUrl) return false;

    try {
        const url = resolveApiUrl(current.apiUrl, "/api/bridge-config");
        const response = await fetch(url, {
            method: "GET",
            headers: { "Accept": "application/json" },
            cache: "no-store",
            credentials: "omit"
        });
        if (!response.ok) throw new Error("HTTP " + response.status);
        const payload = validateBridgeConfig(await response.json());
        const latest = await getSettings();
        if (!latest.enabled || latest.apiUrl !== current.apiUrl) return false;
        // Never let a delayed response replace a newer configuration already cached.
        let effectiveConfig = latest.bridgeConfig;
        if (!effectiveConfig || payload.revision > effectiveConfig.revision) {
            await chrome.storage.local.set({ bridgeConfig: payload });
            effectiveConfig = payload;
        }
        await ensureReloadAlarm(effectiveConfig.settings.reload_interval_minutes);
        await ensureConfigAlarm(effectiveConfig.settings.config_poll_interval_ms);
        await ensureCommandSocket();
        return true;
    } catch (error) {
        console.warn("[BYNEX Monitor Bridge] Не удалось обновить административную конфигурацию; используется последняя сохранённая:", error.message);
        await ensureCommandSocket();
        return false;
    }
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

async function ensureConfigAlarm(configuredIntervalMs) {
    const settings = await getSettings();
    if (!settings.enabled || !settings.apiUrl) {
        await chrome.alarms.clear(CONFIG_ALARM);
        return;
    }
    const intervalMs = Number.isInteger(configuredIntervalMs)
        ? configuredIntervalMs
        : settings.bridgeConfig?.settings?.config_poll_interval_ms ?? DEFAULT_CONFIG_POLL_INTERVAL_MS;
    // Chrome alarms support a minimum period of 0.5 minutes.
    const minutes = Math.max(0.5, intervalMs / 60000);
    const existing = await chrome.alarms.get(CONFIG_ALARM);
    if (!existing || existing.periodInMinutes !== minutes) {
        await chrome.alarms.clear(CONFIG_ALARM);
        chrome.alarms.create(CONFIG_ALARM, {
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

async function executeBridgeCommand(command) {
    if (!command || typeof command.command_id !== "string" ||
        command.command_type !== "diagnostics.ping" || !Number.isInteger(command.seq)) {
        return;
    }
    if (!command.expires_at || Date.parse(command.expires_at) <= Date.now()) {
        await sendCommandSocketMessage("ack", {
            command_id: command.command_id, status: "rejected", reason: "expired"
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

    await sendCommandSocketMessage("ack", {
        command_id: command.command_id, status: "received"
    });
    await sendCommandSocketMessage("command_status", {
        command_id: command.command_id, status: "running"
    });

    let result;
    try {
        const tabs = await chrome.tabs.query({ url: WALLET_URL_PATTERN });
        const walletTab = tabs
            .filter(tab => Number.isInteger(tab.id))
            .sort((a, b) => (b.lastAccessed || 0) - (a.lastAccessed || 0))[0];
        if (!walletTab?.id) {
            throw new Error("wallet_page_missing");
        }
        const response = await chrome.tabs.sendMessage(walletTab.id, {
            type: "BYNEX_COMMAND",
            command
        });
        if (!response || response.ok !== true) {
            throw new Error(response?.error || "bridge_command_failed");
        }
        result = {
            command_id: command.command_id,
            status: "succeeded",
            started_at: response.started_at || new Date().toISOString(),
            completed_at: new Date().toISOString(),
            duration_ms: response.duration_ms || 0,
            result: response.result || {}
        };
    } catch (error) {
        result = {
            command_id: command.command_id,
            status: "failed",
            completed_at: new Date().toISOString(),
            error: String(error?.message || error).slice(0, 500)
        };
    }

    await cacheCommandResult(command.command_id, result);
    await sendCommandSocketMessage("result", result);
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
    await ensureConfigAlarm();
    await refreshBridgeConfig();
    await ensureCommandSocket();
});

chrome.runtime.onStartup.addListener(async () => {
    await ensureReloadAlarm();
    await ensureConfigAlarm();
    await refreshBridgeConfig();
    await ensureCommandSocket();
});

chrome.storage.onChanged.addListener((changes, areaName) => {
    if (areaName !== "local") return;
    if (!changes.enabled && !changes.apiUrl && !changes.bridgeConfig) return;

    if (changes.enabled || changes.apiUrl) {
        ensureReloadAlarm();
        ensureConfigAlarm();
        getSettings().then(settings => {
            if (settings.enabled) refreshBridgeConfig();
            else {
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
        ensureConfigAlarm();
        notifyWalletTabs("BYNEX_CONFIG_UPDATED");
    }
});

chrome.alarms.onAlarm.addListener(async alarm => {
    if (alarm.name === CONFIG_ALARM) {
        await refreshBridgeConfig();
        return;
    }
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
    "/api/bynex-connection",
    "/api/orders/snapshot",
    "/api/orders/transactions"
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
