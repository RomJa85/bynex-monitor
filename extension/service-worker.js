"use strict";

const RELOAD_ALARM = "bynex-wallet-reload";
const RELOAD_INTERVAL_MINUTES = 10;
const WALLET_URL_PATTERN = "https://bynex.io/trading/ru/wallets*";

async function getSettings() {
    return await chrome.storage.local.get({
        enabled: false,
        apiUrl: ""
    });
}

async function ensureReloadAlarm() {
    const { enabled } = await getSettings();

    if (!enabled) {
        await chrome.alarms.clear(RELOAD_ALARM);
        return;
    }

    const existing = await chrome.alarms.get(RELOAD_ALARM);
    if (!existing) {
        chrome.alarms.create(RELOAD_ALARM, {
            delayInMinutes: RELOAD_INTERVAL_MINUTES,
            periodInMinutes: RELOAD_INTERVAL_MINUTES
        });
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
            await chrome.storage.local.set({ enabled: false, apiUrl: "" });
        }
    });
    await ensureReloadAlarm();
});

chrome.runtime.onStartup.addListener(() => {
    ensureReloadAlarm();
});

chrome.storage.onChanged.addListener((changes, areaName) => {
    if (areaName !== "local") return;
    if (!changes.enabled && !changes.apiUrl) return;

    if (changes.enabled) ensureReloadAlarm();

    getSettings().then(settings => {
        notifyWalletTabs(settings.enabled ? "BYNEX_START" : "BYNEX_STOP");
    });
});

chrome.alarms.onAlarm.addListener(async alarm => {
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
                reloadIntervalMinutes: RELOAD_INTERVAL_MINUTES,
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
    "/api/orders/transactions",
]);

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
            credentials: "omit",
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

