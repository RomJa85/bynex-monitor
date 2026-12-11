(() => {
    "use strict";

    const INSTANCE_KEY = "__bynexMonitorBridgeInstance";
    const BALANCE_SELECTOR =
        '[data-testid="wallets.page_h3_total_balance_visibility_visibility"]';
    const CURRENCY_SELECTOR =
        '[data-testid="wallets.page_app-drop_currencylabel_wallet_currency_id"] app-drop-label';

    const ALLOWED_CURRENCIES = new Set(["BYN", "USD", "BTC"]);
    const MUTATION_DEBOUNCE_MS = 250;
    const SESSION_ACTIVITY_BASE_MS = 45_000;
    const SESSION_ACTIVITY_RANDOM_MS = 15_000;
    const DOM_RETRY_MS = 1_000;
    const DOM_RETRY_LIMIT = 60;

    let instance = null;
    let startRequestId = 0;


    const HISTORY_QUEUE_KEY = "bynexHistoryQueue";
    const HISTORY_DEAD_KEY = "bynexHistoryDeadLetter";
    const HISTORY_MAX_QUEUE = 30;
    const HISTORY_MAX_ATTEMPTS = 8;
    const HISTORY_MAX_DEAD = 50;

    // Simple mutex for serializing queue operations
    let historyQueueLock = Promise.resolve();
    function withHistoryQueueLock(fn) {
        const run = historyQueueLock.then(fn, fn);
        historyQueueLock = run.then(() => {}, () => {});
        return run;
    }

    async function loadHistoryQueue() {
        const data = await chrome.storage.local.get(HISTORY_QUEUE_KEY);
        const q = data[HISTORY_QUEUE_KEY];
        if (q == null) return [];
        if (!Array.isArray(q)) throw new Error("history queue corrupted");
        return q;
    }

    async function saveHistoryQueue(queue) {
        await chrome.storage.local.set({ [HISTORY_QUEUE_KEY]: queue });
        return true;
    }

    async function loadDeadLetter() {
        const data = await chrome.storage.local.get(HISTORY_DEAD_KEY);
        const d = data[HISTORY_DEAD_KEY];
        if (d == null) return [];
        if (!Array.isArray(d)) throw new Error("dead-letter corrupted");
        return d;
    }

    async function saveDeadLetter(items) {
        await chrome.storage.local.set({ [HISTORY_DEAD_KEY]: items.slice(-HISTORY_MAX_DEAD) });
        return true;
    }

    // Move events to dead-letter. Returns true only after successful write.
    // Does NOT modify the main queue — caller decides.
    async function moveEventsToDeadLetter(events, reason) {
        if (!events.length) return true;
        const dead = await loadDeadLetter();
        const now = Date.now();
        for (const ev of events) {
            dead.push({
                event_id: ev.event_id,
                assets: ev.assets,
                attempts: ev.attempts || 0,
                failedAt: now,
                reason: reason
            });
        }
        await saveDeadLetter(dead);
        return true;
    }

    async function enqueueHistoryEvent(eventId, assets) {
        return withHistoryQueueLock(async () => {
            let queue;
            try {
                queue = await loadHistoryQueue();
            } catch (e) {
                console.error("[BYNEX Monitor] История: ошибка чтения очереди", e.message);
                throw e;
            }
            if (queue.some(item => item.event_id === eventId)) return false;
            queue.push({
                event_id: eventId,
                assets,
                attempts: 0,
                nextAttemptAt: Date.now()
            });
            if (queue.length > HISTORY_MAX_QUEUE) {
                const overflow = queue.splice(0, queue.length - HISTORY_MAX_QUEUE);
                try {
                    await moveEventsToDeadLetter(overflow, "queue_overflow");
                } catch (e) {
                    // Restore overflow if dead-letter write failed
                    queue.unshift(...overflow);
                    console.error("[BYNEX Monitor] История: не удалось сохранить overflow в dead-letter", e.message);
                    throw e;
                }
            }
            await saveHistoryQueue(queue);
            return true;
        });
    }

    async function flushHistoryQueue(historyEndpoint) {
        return withHistoryQueueLock(async () => {
            let queue;
            try {
                queue = await loadHistoryQueue();
            } catch (e) {
                console.error("[BYNEX Monitor] История: ошибка чтения очереди", e.message);
                return;
            }
            if (!queue.length) return;
            const now = Date.now();
            const remaining = [];
            const toDead = [];
            for (const item of queue) {
                if (item.attempts >= HISTORY_MAX_ATTEMPTS) {
                    toDead.push(item);
                    continue;
                }
                if (item.nextAttemptAt > now) {
                    remaining.push(item);
                    continue;
                }
                try {
                    const res = await fetch(historyEndpoint.toString(), {
                        method: "POST",
                        headers: { "Content-Type": "application/json" },
                        body: JSON.stringify({ event_id: item.event_id, assets: item.assets }),
                        cache: "no-store",
                        credentials: "omit"
                    });
                    if (!res.ok) throw new Error("HTTP " + res.status);
                    const body = await res.json();
                    if (body?.ok !== true) throw new Error("ok !== true");
                    // success — drop from queue
                } catch (err) {
                    item.attempts += 1;
                    const delay = Math.min(300000, 2000 * Math.pow(2, item.attempts));
                    item.nextAttemptAt = Date.now() + delay;
                    remaining.push(item);
                    console.warn("[BYNEX Monitor] История: повтор для", item.event_id, err.message);
                }
            }
            // Move exhausted to dead-letter first; only remove from main queue after success
            if (toDead.length) {
                try {
                    await moveEventsToDeadLetter(toDead, "max_attempts_exceeded");
                } catch (e) {
                    // Keep them in main queue
                    remaining.push(...toDead);
                    console.error("[BYNEX Monitor] История: dead-letter write failed, keeping events", e.message);
                }
            }
            try {
                await saveHistoryQueue(remaining);
            } catch (e) {
                console.error("[BYNEX Monitor] История: не удалось сохранить очередь", e.message);
                // Do not pretend success — original queue remains until next successful write
            }
        });
    }

    function log(...args) {
        console.info("[BYNEX Monitor]", ...args);
    }

    async function sendConnectionDiagnostic(details = {}) {
        const activeInstance = instance;
        if (!activeInstance || activeInstance.stopped || !activeInstance.apiUrl) return;
        try {
            const endpoint = new URL(activeInstance.apiUrl);
            if (!endpoint.pathname.endsWith("/api/wallet-balance")) return;
            endpoint.pathname = endpoint.pathname.slice(0, -"/api/wallet-balance".length) + "/api/bynex-connection";
            await fetch(endpoint.toString(), {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify(details),
                cache: "no-store",
                credentials: "omit"
            });
        } catch (error) {
            console.warn("[BYNEX Monitor] Не удалось передать диагностику связи:", error.message);
        }
    }

    function stopBridge() {
        startRequestId += 1;
        if (!instance) return;
        instance.stopped = true;
        if (instance.observer) instance.observer.disconnect();
        if (instance.debounceTimer !== null) clearTimeout(instance.debounceTimer);
        if (instance.sessionActivityTimer !== null) clearTimeout(instance.sessionActivityTimer);
        if (instance.domRetryTimer !== null) clearTimeout(instance.domRetryTimer);
        if (instance.extendedBalancesTimer !== null) clearInterval(instance.extendedBalancesTimer);
        if (instance.ordersTimer !== null) clearInterval(instance.ordersTimer);
        if (instance.connectionHeartbeatTimer !== null) clearInterval(instance.connectionHeartbeatTimer);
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

    async function sendExtendedBalances() {
        const activeInstance = instance;
        if (!activeInstance || activeInstance.stopped || !activeInstance.apiUrl) return;

        try {
            const rawAuthData = localStorage.getItem("bynex_token");
            if (!rawAuthData) {
                await sendConnectionDiagnostic({ page_present: true, api_check: true, auth_state: "no_token", api_ok: false, api_status: null });
                return;
            }

            let authData;
            try {
                authData = JSON.parse(rawAuthData);
            } catch {
                log("Расширенный баланс: некорректный формат авторизации.");
                await sendConnectionDiagnostic({ page_present: true, api_check: true, auth_state: "invalid_token_data", api_ok: false, api_status: null });
                return;
            }

            const token = typeof authData?.token === "string" ? authData.token : "";
            if (!token) {
                await sendConnectionDiagnostic({ page_present: true, api_check: true, auth_state: "no_token", api_ok: false, api_status: null });
                return;
            }

            const response = await fetch(
                "https://bynex.io/trading/ru/api/balance/extended",
                {
                    method: "GET",
                    headers: {
                        "Accept": "application/json, text/plain, */*",
                        "Authorization": "Bearer " + token
                    },
                    referrer: "https://bynex.io/trading/ru/wallets",
                    mode: "cors",
                    credentials: "include",
                    cache: "no-store"
                }
            );

            if (!response.ok) {
                log("Получение расширенного баланса: HTTP", response.status);
                await sendConnectionDiagnostic({
                    page_present: true, api_check: true,
                    auth_state: response.status === 401 || response.status === 403 ? "unauthorized" : "api_error",
                    api_ok: false, api_status: response.status
                });
                return;
            }

            const data = await response.json();
            if (!Array.isArray(data)) {
                log("Расширенный баланс: неожиданный формат ответа.");
                await sendConnectionDiagnostic({ page_present: true, api_check: true, auth_state: "unexpected_response", api_ok: false, api_status: response.status });
                return;
            }
            await sendConnectionDiagnostic({ page_present: true, api_check: true, auth_state: "authenticated", api_ok: true, api_status: response.status });

            // Full snapshot for history (includes zeros) + filtered for existing endpoint
            const fullAssets = [];
            const nonzeroAssets = [];
            for (const item of data) {
                if (!item || typeof item.currency !== "string") continue;
                const currency = item.currency.trim().toUpperCase();
                if (!/^[A-Z0-9]{2,12}$/.test(currency)) continue;
                const balanceStr = String(item.balance ?? "0");
                const ordersStr = String(item.ordersAmount ?? "0");
                const rateStr = item.usdRate == null ? null : String(item.usdRate);
                fullAssets.push({
                    currency,
                    balance: balanceStr,
                    ordersAmount: ordersStr,
                    usdRate: rateStr
                });
                const balance = Number(balanceStr);
                const ordersAmount = Number(ordersStr);
                if (!Number.isFinite(balance) || balance < 0 || !Number.isFinite(ordersAmount) || ordersAmount < 0) continue;
                const total = balance + ordersAmount;
                if (Number.isFinite(total) && total > 0) {
                    nonzeroAssets.push({ currency, balance, ordersAmount });
                }
            }

            if (instance !== activeInstance || activeInstance.stopped) return;

            const endpoint = new URL(activeInstance.apiUrl);
            if (!endpoint.pathname.endsWith("/api/wallet-balance")) {
                log("Расширенный баланс: некорректный адрес API сервера.");
                return;
            }

            // Existing endpoint (unchanged behaviour)
            const assetsEndpoint = new URL(endpoint);
            assetsEndpoint.pathname = assetsEndpoint.pathname.replace(
                /\/api\/wallet-balance$/,
                "/api/wallet-assets"
            );

            // New history endpoint with full snapshot + unique event_id
            const historyEndpoint = new URL(endpoint);
            historyEndpoint.pathname = historyEndpoint.pathname.replace(
                /\/api\/wallet-balance$/,
                "/api/wallet-extended"
            );
            const eventId = (typeof crypto !== "undefined" && crypto.randomUUID)
                ? crypto.randomUUID()
                : Date.now().toString(36) + Math.random().toString(36).slice(2);

            // Reliable history delivery with queue + retries (does not block assets upload)
            enqueueHistoryEvent(eventId, fullAssets).then(() => flushHistoryQueue(historyEndpoint)).catch(err => {
                console.warn("[BYNEX Monitor] История: ошибка постановки в очередь:", err.message);
            });

            // Continue with existing nonzero assets upload
            const assets = nonzeroAssets;

            const upload = await fetch(assetsEndpoint.toString(), {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({ assets }),
                cache: "no-store",
                credentials: "omit"
            });
            if (!upload.ok) throw new Error("HTTP " + upload.status);
            const result = await upload.json();
            if (result?.ok !== true || !Array.isArray(result.wallet_assets?.assets)) {
                throw new Error("Сервер не подтвердил обработку остатков кошелька");
            }

            if (instance !== activeInstance || activeInstance.stopped) return;
            log("Переданы ненулевые остатки валют:", result.wallet_assets.assets.length);
        } catch (error) {
            await sendConnectionDiagnostic({ page_present: true, api_check: true, auth_state: "api_unreachable", api_ok: false, api_status: null });
            console.error("[BYNEX Monitor] Ошибка обновления расширенных балансов:", error.message);
        }
    }

    async function sendWalletBalance() {
        const activeInstance = instance;
        if (!activeInstance || activeInstance.stopped) return;

        const current = readWalletBalance();
        if (!current) {
            console.warn("[BYNEX Monitor] Баланс или валюта пока не доступны.");
            return;
        }

        const signature = current.currency + ":" + current.balance;
        if (signature === activeInstance.lastSignature) return;
        if (activeInstance.sending) {
            activeInstance.sendPending = true;
            return;
        }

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
            log("Баланс передан:", result.wallet_balance.currency,
                result.wallet_balance.balance);
        } catch (error) {
            console.error("[BYNEX Monitor] Ошибка передачи баланса:", error);
        } finally {
            activeInstance.sending = false;
            if (activeInstance.sendPending) {
                activeInstance.sendPending = false;
                scheduleSend();
            }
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


    function extractOrderList(payload, depth = 0) {
        if (depth > 5) return null;
        if (Array.isArray(payload)) {
            if (payload.length === 0) return payload;
            if (payload.some(item => item && typeof item === "object" && item.id != null)) return payload;
            return null;
        }
        if (!payload || typeof payload !== "object") return null;
        for (const key of ["orders", "orderList", "items", "content", "list", "rows", "records", "result", "data"]) {
            if (Object.prototype.hasOwnProperty.call(payload, key)) {
                const found = extractOrderList(payload[key], depth + 1);
                if (found !== null) return found;
            }
        }
        return null;
    }

    function normalizeOpenOrder(item) {
        if (!item || typeof item !== "object" || item.id == null) return null;
        const pair = String(item.currencyPair || "").toUpperCase();
        if (!/^[A-Z0-9]{2,12}-[A-Z0-9]{2,12}$/.test(pair)) return null;
        return {
            id: String(item.id),
            orderType: String(item.orderType || ""),
            currencyPair: pair,
            price: String(item.price ?? ""),
            amount: String(item.amount ?? ""),
            rest: String(item.rest ?? item.amount ?? ""),
            executionPercent: String(item.executionPercent ?? "0"),
            status: String(item.status ?? ""),
            createDate: item.createDate ?? null
        };
    }

    async function sendOrderTransactions(orderId, token, endpoint) {
        const response = await fetch(
            "https://bynex.io/trading/ru/api/order/transactions/" + encodeURIComponent(orderId),
            {
                method: "GET",
                headers: {
                    "Accept": "application/json, text/plain, */*",
                    "Authorization": "Bearer " + token
                },
                referrer: "https://bynex.io/trading/ru/wallets",
                mode: "cors",
                credentials: "include",
                cache: "no-store"
            }
        );
        if (!response.ok) throw new Error("HTTP " + response.status);
        const transactions = await response.json();
        if (!Array.isArray(transactions)) throw new Error("Некорректный ответ API транзакций");

        const normalized = transactions.map(item => {
            if (!item || typeof item !== "object" || item.amount === null || item.amount === undefined) {
                throw new Error("В транзакции отсутствует сумма исполнения");
            }
            const amount = String(item.amount).trim();
            if (!/^(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/.test(amount) || !Number.isFinite(Number(amount)) || Number(amount) <= 0) {
                throw new Error("Некорректная сумма исполнения в транзакции");
            }
            return {
                amount,
                price: String(item.price ?? ""),
                fee: String(item.fee ?? "0"),
                totalWithoutFee: String(item.totalWithoutFee ?? "0"),
                totalWithFee: String(item.totalWithFee ?? "0"),
                date: item.date ?? null
            };
        });
        const upload = await fetch(endpoint, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ order_id: String(orderId), transactions: normalized }),
            cache: "no-store",
            credentials: "omit"
        });
        if (!upload.ok) throw new Error("Не удалось передать итог ордера: HTTP " + upload.status);
        const uploadResult = await upload.json();
        if (!uploadResult || uploadResult.ok !== true || uploadResult.processed !== true) {
            throw new Error(
                uploadResult?.processed === false
                    ? "Сервер не обработал итог ордера"
                    : "Некорректное подтверждение обработки ордера сервером"
            );
        }
    }

    async function pollOrders() {
        const activeInstance = instance;
        if (!activeInstance || activeInstance.stopped || !activeInstance.apiUrl || activeInstance.ordersPolling) return;
        activeInstance.ordersPolling = true;
        try {
            const rawAuthData = localStorage.getItem("bynex_token");
            if (!rawAuthData) return;
            let authData;
            try {
                authData = JSON.parse(rawAuthData);
            } catch {
                return;
            }
            const token = typeof authData?.token === "string" ? authData.token : "";
            if (!token) return;

            const sourceOrders = [];
            const pageSize = 25;
            let page = 1;
            for (; page <= 20; page += 1) {
                const response = await fetch(
                    "https://bynex.io/trading/ru/api/order/list/trading?page=" + page +
                    "&pageSize=" + pageSize + "&status=confirmed&status=notConfirmed",
                    {
                        method: "GET",
                        headers: {
                            "Accept": "application/json, text/plain, */*",
                            "Authorization": "Bearer " + token
                        },
                        referrer: "https://bynex.io/trading/ru/wallets",
                        mode: "cors",
                        credentials: "include",
                        cache: "no-store"
                    }
                );
                if (!response.ok) throw new Error("Список открытых ордеров: HTTP " + response.status);
                const payload = await response.json();
                const pageOrders = extractOrderList(payload);
                if (pageOrders === null) throw new Error("Не удалось распознать формат списка открытых ордеров");
                sourceOrders.push(...pageOrders);
                if (pageOrders.length < pageSize) break;
            }
            if (page > 20) throw new Error("Достигнут предел страниц списка открытых ордеров; снимок не отправлен");
            const orders = sourceOrders.map(normalizeOpenOrder).filter(Boolean);
            if (orders.length !== sourceOrders.length) {
                throw new Error("В списке открытых ордеров обнаружены записи неизвестного формата");
            }

            const snapshotEndpoint = new URL(activeInstance.apiUrl);
            if (!snapshotEndpoint.pathname.endsWith("/api/wallet-balance")) {
                throw new Error("Некорректный адрес API сервера");
            }
            snapshotEndpoint.pathname = snapshotEndpoint.pathname.replace(
                /\/api\/wallet-balance$/,
                "/api/orders/snapshot"
            );
            const snapshotResponse = await fetch(snapshotEndpoint.toString(), {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({ orders }),
                cache: "no-store",
                credentials: "omit"
            });
            if (!snapshotResponse.ok) throw new Error("Передача списка ордеров: HTTP " + snapshotResponse.status);
            const snapshot = await snapshotResponse.json();

            const transactionEndpoint = new URL(activeInstance.apiUrl);
            transactionEndpoint.pathname = transactionEndpoint.pathname.replace(
                /\/api\/wallet-balance$/,
                "/api/orders/transactions"
            );
            const pendingIds = Array.isArray(snapshot.pending_ids) ? snapshot.pending_ids : [];
            for (const orderId of pendingIds) {
                if (instance !== activeInstance || activeInstance.stopped) return;
                try {
                    await sendOrderTransactions(orderId, token, transactionEndpoint.toString());
                } catch (error) {
                    console.warn("[BYNEX Monitor] Итоговая проверка ордера " + orderId + " отложена:", error.message);
                }
            }
            activeInstance.lastOrdersPollAt = Date.now();
        } catch (error) {
            console.warn("[BYNEX Monitor] Мониторинг ордеров:", error.message);
        } finally {
            activeInstance.ordersPolling = false;
        }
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
        sendWalletBalance();
        sendConnectionDiagnostic({ page_present: true, auth_state: "checking" });
        instance.connectionHeartbeatTimer = setInterval(() => {
            sendConnectionDiagnostic({ page_present: true });
        }, 15_000);
        sendExtendedBalances();
        instance.extendedBalancesTimer = setInterval(sendExtendedBalances, 60_000);
        pollOrders();
        instance.ordersTimer = setInterval(pollOrders, 12_000);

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
            sendPending: false,
            debounceTimer: null,
            observer: null,
            sessionActivityTimer: null,
            domRetryTimer: null,
            extendedBalancesTimer: null,
            ordersTimer: null,
            ordersPolling: false,
            lastOrdersPollAt: null,
            connectionHeartbeatTimer: null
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
