(() => {
    "use strict";

    const INSTANCE_KEY = "__bynexMonitorBridgeInstance";
    const BALANCE_SELECTOR =
        '[data-testid="wallets.page_h3_total_balance_visibility_visibility"]';
    const CURRENCY_SELECTOR =
        '[data-testid="wallets.page_app-drop_currencylabel_wallet_currency_id"] app-drop-label';

    const ALLOWED_CURRENCIES = new Set(["BYN", "USD", "BTC"]);
    const HEARTBEAT_MS = 30_000;
    const MUTATION_DEBOUNCE_MS = 250;
    const SESSION_ACTIVITY_BASE_MS = 45_000;
    const SESSION_ACTIVITY_RANDOM_MS = 15_000;
    const DOM_RETRY_MS = 1_000;
    const DOM_RETRY_LIMIT = 60;

    let instance = null;
    let startRequestId = 0;

    function log(...args) {
        console.info("[BYNEX Monitor]", ...args);
    }

    function stopBridge() {
        startRequestId += 1;
        if (!instance) return;
        instance.stopped = true;
        if (instance.observer) instance.observer.disconnect();
        if (instance.debounceTimer !== null) clearTimeout(instance.debounceTimer);
        if (instance.heartbeatTimer !== null) clearInterval(instance.heartbeatTimer);
        if (instance.sessionActivityTimer !== null) clearTimeout(instance.sessionActivityTimer);
        if (instance.domRetryTimer !== null) clearTimeout(instance.domRetryTimer);
        instance = null;
        log("Bridge остановлен.");
    }

    function readWalletBalance() {
        const balanceElement = document.querySelector(BALANCE_SELECTOR);
        const currencyElement = document.querySelector(CURRENCY_SELECTOR);
        if (!balanceElement || !currencyElement) return null;

        const paragraphs = balanceElement.querySelectorAll("p");
        const rawBalance = paragraphs[1]?.innerText?.trim();
        const currency = currencyElement.innerText.trim().toUpperCase();

        if (!rawBalance || !ALLOWED_CURRENCIES.has(currency)) return null;

        const normalized = rawBalance.replace(/[\s\u00a0\u202f]/g, "").replace(",", ".");
        const balance = Number(normalized);

        if (!Number.isFinite(balance) || balance < 0) return null;
        return { currency, balance };
    }

    async function sendWalletBalance(force = false) {
        const activeInstance = instance;
        if (!activeInstance || activeInstance.stopped || activeInstance.sending) return;

        const current = readWalletBalance();
        if (!current) {
            console.warn("[BYNEX Monitor] Баланс или валюта пока не доступны.");
            return;
        }

        const signature = current.currency + ":" + current.balance;
        const now = Date.now();
        if (!force && signature === activeInstance.lastSignature &&
            now - activeInstance.lastSentAt < HEARTBEAT_MS) return;

        const apiUrl = activeInstance.apiUrl;
        if (!apiUrl) {
            log("Адрес сервера не настроен. Продление сессии продолжает работать.");
            return;
        }

        activeInstance.sending = true;
        try {
            const response = await fetch(apiUrl, {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify(current),
                cache: "no-store",
                credentials: "omit"
            });

            if (!response.ok) throw new Error("HTTP " + response.status);
            const result = await response.json();

            if (instance !== activeInstance || activeInstance.stopped) return;
            activeInstance.lastSignature = signature;
            activeInstance.lastSentAt = Date.now();
            log("Баланс передан:", result.wallet_balance.currency,
                result.wallet_balance.balance);
        } catch (error) {
            console.error("[BYNEX Monitor] Ошибка передачи баланса:", error);
        } finally {
            activeInstance.sending = false;
        }
    }

    function scheduleSend() {
        if (!instance || instance.stopped) return;
        if (instance.debounceTimer !== null) clearTimeout(instance.debounceTimer);
        instance.debounceTimer = setTimeout(() => {
            if (!instance || instance.stopped) return;
            instance.debounceTimer = null;
            sendWalletBalance();
        }, MUTATION_DEBOUNCE_MS);
    }

    function dispatchSessionActivity() {
        if (!instance || instance.stopped) return;

        if (document.body) {
            document.body.dispatchEvent(new MouseEvent("mousemove", {
                bubbles: true,
                cancelable: true,
                clientX: 500,
                clientY: 300,
                view: window
            }));
            log("Событие активности отправлено.");
        }

        const delay = SESSION_ACTIVITY_BASE_MS +
            Math.floor(Math.random() * SESSION_ACTIVITY_RANDOM_MS) + 1;
        instance.sessionActivityTimer = setTimeout(dispatchSessionActivity, delay);
    }

    function startWhenDomReady(settings, attempt = 0) {
        if (!instance || instance.stopped) return;

        const balanceElement = document.querySelector(BALANCE_SELECTOR);
        const currencyElement = document.querySelector(CURRENCY_SELECTOR);

        if (!balanceElement || !currencyElement) {
            if (attempt >= DOM_RETRY_LIMIT) {
                console.error("[BYNEX Monitor] Не найдены элементы кошелька за 60 секунд.");
                return;
            }
            instance.domRetryTimer = setTimeout(
                () => startWhenDomReady(settings, attempt + 1),
                DOM_RETRY_MS
            );
            return;
        }

        instance.domRetryTimer = null;
        instance.apiUrl = settings.apiUrl || "";
        instance.observer = new MutationObserver(scheduleSend);
        instance.observer.observe(balanceElement, {
            childList: true, subtree: true, characterData: true
        });
        instance.observer.observe(currencyElement, {
            childList: true, subtree: true, characterData: true
        });

        dispatchSessionActivity();
        sendWalletBalance(true);
        instance.heartbeatTimer = setInterval(
            () => sendWalletBalance(true),
            HEARTBEAT_MS
        );

        log("Bridge запущен. Перезагрузка страницы — каждые 10 минут.");
    }

    async function startBridge() {
        const requestId = ++startRequestId;
        const settings = await chrome.storage.local.get({
            enabled: false,
            apiUrl: ""
        });
        if (requestId !== startRequestId) return;
        if (!settings.enabled) {
            stopBridge();
            return;
        }

        stopBridge();
        instance = {
            stopped: false,
            apiUrl: settings.apiUrl || "",
            sending: false,
            lastSignature: null,
            lastSentAt: 0,
            debounceTimer: null,
            observer: null,
            heartbeatTimer: null,
            sessionActivityTimer: null,
            domRetryTimer: null
        };

        startWhenDomReady(settings);
    }

    chrome.runtime.onMessage.addListener(message => {
        if (message?.type === "BYNEX_START") startBridge();
        if (message?.type === "BYNEX_STOP") stopBridge();
    });

    // Защита от повторного исполнения скрипта в одном документе.
    if (window[INSTANCE_KEY]?.stop) {
        window[INSTANCE_KEY].stop();
    }
    window[INSTANCE_KEY] = { stop: stopBridge };

    startBridge();
})();
