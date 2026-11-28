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
