(() => {
    "use strict";

    const INSTANCE_KEY = "__bynexMonitorBridgeInstance";
    const BALANCE_SELECTOR =
        '[data-testid="wallets.page_h3_total_balance_visibility_visibility"]';
    const CURRENCY_SELECTOR =
        '[data-testid="wallets.page_app-drop_currencylabel_wallet_currency_id"] app-drop-label';

    const ALLOWED_CURRENCIES = new Set(["BYN", "USD", "BTC"]);
    const DEFAULT_BRIDGE_CONFIG = {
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
        config_poll_interval_ms: 60000
    };

    let instance = null;
    let startRequestId = 0;

    // Защита от повторной доставки команды в рамках одного документа.
    const commandExecutions = new Map();
    const commandResults = new Map();
    const commandStages = new Map();
    const MAX_COMMAND_RESULTS = 100;

    function setCommandStage(command, stage) {
        const commandId = String(command?.command_id || "unknown");
        commandStages.set(commandId, stage);
        bridgeLogger.info("Команда Bridge: этап", {
            command_type: command?.command_type || "unknown",
            command_id: commandId,
            stage
        });
        while (commandStages.size > MAX_COMMAND_RESULTS) {
            commandStages.delete(commandStages.keys().next().value);
        }
    }

    // Ограничиваем не только ожидание заголовков, но и чтение тела ответа.
    // Это важно: fetch() может вернуть HTTP 200, а response.json()/text() зависнуть.
    async function fetchTextWithTimeout(url, options, timeoutMs, label) {
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), timeoutMs);
        try {
            const response = await fetch(url, {
                ...options,
                signal: controller.signal
            });
            const text = await response.text();
            return { response, text };
        } catch (error) {
            if (controller.signal.aborted) {
                throw new Error(label + "_timeout_" + timeoutMs + "ms");
            }
            throw error;
        } finally {
            clearTimeout(timer);
        }
    }

    function timestampedConsole(method, ...args) {
        const now = new Date();
        const time = now.toLocaleTimeString("ru-RU", { hour12: false }) +
            "." + String(now.getMilliseconds()).padStart(3, "0");
        console[method]("[BYNEX Monitor] [" + time + "]", ...args);
    }

    const bridgeLogger = {
        info: (...args) => timestampedConsole("info", ...args),
        warn: (...args) => timestampedConsole("warn", ...args),
        error: (...args) => timestampedConsole("error", ...args)
    };


    const historyJournal = globalThis.BynexHistoryJournal.createHistoryJournal({
        storage: chrome.storage.local,
        fetchImpl: async (_url, options) => {
            const payload = options && options.body ? JSON.parse(options.body) : {};
            const result = await localApi("/api/wallet-extended", payload);
            if (result.error && !result.status) throw new Error(result.error);
            return {
                ok: !!result.ok,
                status: result.status || 0,
                json: async () => result.body
            };
        },
        log: bridgeLogger
    });
    const enqueueHistoryEvent = historyJournal.enqueueHistoryEvent;
    const flushHistoryQueue = historyJournal.flushHistoryQueue;

    async function localApi(path, body) {
        try {
            const result = await chrome.runtime.sendMessage({
                type: "BYNEX_API",
                path,
                body
            });
            return result || { ok: false, error: "no response" };
        } catch (e) {
            return { ok: false, error: e.message || "sendMessage failed" };
        }
    }

    async function localFetchLike(path, body) {
        const result = await localApi(path, body);
        if (result.error && !result.status) {
            throw new Error(result.error);
        }
        return {
            ok: !!result.ok,
            status: result.status || 0,
            json: async () => result.body
        };
    }


    function log(...args) {
        bridgeLogger.info(...args);
    }

    function formatBridgeConfig(config) {
        const seconds = value => Number((value / 1000).toFixed(3));
        const reloadSeconds = config.reload_interval_minutes * 60;
        return {
            "Задержка debounce": seconds(config.mutation_debounce_ms) + " сек",
            "Активность сессии": seconds(config.session_activity_base_ms) +
                " сек + случайно до " + seconds(config.session_activity_random_ms) + " сек",
            "Повтор поиска DOM": seconds(config.dom_retry_ms) + " сек",
            "Максимум попыток поиска DOM": config.dom_retry_limit,
            "Heartbeat": seconds(config.connection_heartbeat_ms) + " сек",
            "Обновление остатков": seconds(config.extended_balances_interval_ms) + " сек",
            "Проверка ордеров": seconds(config.orders_interval_ms) + " сек",
            "Глубина истории ордеров": config.order_history_days + " дней",
            "Размер страницы истории": config.order_history_page_size + " записей",
            "Перезагрузка страницы": reloadSeconds + " сек (" +
                config.reload_interval_minutes + " мин)",
            "Опрос конфигурации": seconds(config.config_poll_interval_ms) + " сек"
        };
    }

    function logAppliedBridgeConfig(config, revision, changed) {
        const revisionLabel = Number.isInteger(revision) ? revision : "неизвестна";
        log(
            changed
                ? "Настройки Bridge изменены (revision " + revisionLabel + "):"
                : "Применена конфигурация Bridge (revision " + revisionLabel + "):",
            formatBridgeConfig(config)
        );
    }

    async function sendConnectionDiagnostic(details = {}) {
        const activeInstance = instance;
        if (!activeInstance || activeInstance.stopped || !activeInstance.apiUrl) return;
        try {
            const endpoint = new URL(activeInstance.apiUrl);
            if (!endpoint.pathname.endsWith("/api/wallet-balance")) return;
            await localApi("/api/bynex-connection", details);
        } catch (error) {
            bridgeLogger.warn("Не удалось передать диагностику связи:", error.message);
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
        if (instance.arbitrageTransactionsTimer !== null) clearTimeout(instance.arbitrageTransactionsTimer);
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

    async function syncExternalTransfers(token, activeInstance) {
        const storageKey = "bynex_monitor_external_transfers_sync_at";
        const now = Date.now();
        const lastSync = Number(localStorage.getItem(storageKey) || 0);
        // Poll at most every six hours. The rolling seven-day window repairs missed syncs.
        if (Number.isFinite(lastSync) && now - lastSync < 6 * 60 * 60 * 1000) return;
        const from = now - 7 * 24 * 60 * 60 * 1000;
        const to = now;
        const records = [];
        for (const type of ["in", "out"]) {
            for (let page = 1; page <= 100; page++) {
                const url = "https://bynex.io/trading/ru/api/balance/done/" +
                    type + "/null/" + from + "/" + to + "/" + page + "/10";
                const response = await fetch(url, {
                    method: "GET",
                    headers: {
                        "Accept": "application/json, text/plain, */*",
                        "Authorization": "Bearer " + token
                    },
                    referrer: type === "in"
                        ? "https://bynex.io/trading/ru/history/deposits"
                        : "https://bynex.io/trading/ru/history/withdrawals",
                    mode: "cors",
                    credentials: "include",
                    cache: "no-store"
                });
                if (!response.ok) throw new Error("История " + type + ": HTTP " + response.status);
                const pageItems = await response.json();
                if (!Array.isArray(pageItems)) throw new Error("История " + type + ": неверный формат");
                for (const item of pageItems) {
                    if (!item || String(item.status).toUpperCase() !== "DONE" ||
                        String(item.currency).toUpperCase() !== "BYN" ||
                        !["in", "out"].includes(String(item.type).toLowerCase())) continue;
                    records.push({
                        id: item.id,
                        type: String(item.type).toLowerCase(),
                        currency: "BYN",
                        createDate: item.createDate,
                        amount: item.amount,
                        fee: item.fee ?? 0,
                        totalAmount: item.totalAmount ?? item.amount,
                        status: "DONE"
                    });
                }
                if (pageItems.length < 10) break;
            }
        }
        if (instance !== activeInstance || activeInstance.stopped) return;
        const result = await localApi("/api/external-transfers", { records });
        if (!result.ok || !result.body?.ok) {
            throw new Error(result.error || result.body?.error || "сервер не подтвердил импорт");
        }
        localStorage.setItem(storageKey, String(now));
        log("Внешние операции BYN синхронизированы:", result.body.inserted || 0);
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
                bridgeLogger.warn("История: ошибка постановки в очередь:", err.message);
            });

            // Continue with existing nonzero assets upload
            const assets = nonzeroAssets;

            const upload = await localFetchLike("/api/wallet-assets", { assets });
            if (!upload.ok) throw new Error("HTTP " + upload.status);
            const result = await upload.json();
            if (result?.ok !== true || !Array.isArray(result.wallet_assets?.assets)) {
                throw new Error("Сервер не подтвердил обработку остатков кошелька");
            }

            if (instance !== activeInstance || activeInstance.stopped) return;
            log("Переданы ненулевые остатки валют:", result.wallet_assets.assets.length);
            try {
                await syncExternalTransfers(token, activeInstance);
            } catch (transferError) {
                bridgeLogger.warn("Внешние операции: синхронизация отложена:", transferError.message);
            }
        } catch (error) {
            await sendConnectionDiagnostic({ page_present: true, api_check: true, auth_state: "api_unreachable", api_ok: false, api_status: null });
            bridgeLogger.error("Ошибка обновления расширенных балансов:", error.message);
        }
    }

    async function sendWalletBalance() {
        const activeInstance = instance;
        if (!activeInstance || activeInstance.stopped) return;

        const current = readWalletBalance();
        if (!current) {
            bridgeLogger.warn("Баланс или валюта пока не доступны.");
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
            const response = await localFetchLike("/api/wallet-balance", current);

            if (!response.ok) throw new Error("HTTP " + response.status);
            const result = await response.json();

            if (instance !== activeInstance || activeInstance.stopped) return;
            activeInstance.lastSignature = signature;
            log("Баланс передан:", result.wallet_balance.currency,
                result.wallet_balance.balance);
        } catch (error) {
            bridgeLogger.error("Ошибка передачи баланса:", error);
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
        }, instance.config.mutation_debounce_ms);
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

        const delay = instance.config.session_activity_base_ms +
            Math.floor(Math.random() * instance.config.session_activity_random_ms) + 1;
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

    const ORDER_HISTORY_CATEGORIES = ["canceled", "partlyCompleted", "completed"];
    const ORDER_HISTORY_CURSOR_KEY = "bynex_monitor_order_history_cursor_v1";
    const ORDER_HISTORY_DEFAULT_DAYS = 7;
    const ORDER_HISTORY_DEFAULT_PAGE_SIZE = 50;
    const ORDER_HISTORY_SETTINGS_KEY = "bynex_monitor_order_history_settings_v1";
    const ORDER_HISTORY_OVERLAP_MS = 5 * 60 * 1000;
    const ORDER_HISTORY_MAX_PAGES = 100;

    function extractOrderHistoryList(payload, depth = 0) {
        if (depth > 6) return null;
        if (Array.isArray(payload)) {
            if (payload.length === 0) return payload;
            if (payload.some(item =>
                item && typeof item === "object" &&
                item.order && typeof item.order === "object" &&
                item.order.id != null
            )) return payload;
            return null;
        }
        if (!payload || typeof payload !== "object") return null;
        for (const key of [
            "deals", "orders", "items", "content", "list",
            "rows", "records", "result", "data"
        ]) {
            if (Object.prototype.hasOwnProperty.call(payload, key)) {
                const found = extractOrderHistoryList(payload[key], depth + 1);
                if (found !== null) return found;
            }
        }
        return null;
    }

    async function fetchOrderHistoryCategory(token, category, from, to, pageSize, activeInstance) {
        const records = [];
        let completed = false;

        for (let page = 1; page <= ORDER_HISTORY_MAX_PAGES; page += 1) {
            if (instance !== activeInstance || activeInstance.stopped) {
                throw new Error("Bridge остановлен во время загрузки истории ордеров");
            }
            const url = "https://bynex.io/trading/ru/api/deals/null/" +
                from + "/" + to + "/" + page + "/" + pageSize +
                "/list/" + category + ",trading";
            const response = await fetch(url, {
                method: "GET",
                headers: {
                    "Accept": "application/json, text/plain, */*",
                    "Authorization": "Bearer " + token
                },
                referrer: "https://bynex.io/trading/ru/wallets",
                mode: "cors",
                credentials: "include",
                cache: "no-store"
            });
            if (!response.ok) {
                throw new Error("История ордеров " + category + ": HTTP " + response.status);
            }
            const payload = await response.json();
            const pageRecords = extractOrderHistoryList(payload);
            if (pageRecords === null) {
                throw new Error("Не удалось распознать формат истории ордеров " + category);
            }
            records.push(...pageRecords);
            if (pageRecords.length < pageSize) {
                completed = true;
                break;
            }
        }

        if (!completed) {
            throw new Error(
                "Достигнут предел страниц истории ордеров " + category +
                "; курсор не обновлён"
            );
        }
        return records;
    }

    async function uploadOrderHistory(category, records, activeInstance) {
        for (let offset = 0; offset < records.length; offset += 500) {
            if (instance !== activeInstance || activeInstance.stopped) {
                throw new Error("Bridge остановлен до передачи истории ордеров");
            }
            const batch = records.slice(offset, offset + 500);
            const response = await localApi("/api/orders/history", {
                exchange_name: "Bynex",
                category,
                records: batch
            });
            if (!response.ok || response.body?.ok !== true) {
                throw new Error(
                    response.error || response.body?.error ||
                    "Сервер не подтвердил импорт истории " + category
                );
            }
        }
    }

    async function syncOrderHistory(token, activeInstance, options = {}) {
        const requestedOrderId = options.orderId == null ? null : String(options.orderId);
        if (activeInstance.orderHistorySyncing) {
            if (requestedOrderId) {
                activeInstance.pendingOrderHistoryIds ||= [];
                if (!activeInstance.pendingOrderHistoryIds.some(item =>
                    String(typeof item === "object" ? item.orderId : item) === requestedOrderId
                )) {
                    activeInstance.pendingOrderHistoryIds.push({
                        orderId: requestedOrderId,
                        fromTimestamp: options.fromTimestamp
                    });
                }
            }
            return false;
        }
        activeInstance.orderHistorySyncing = true;
        const now = Date.now();
        const targetOrderId = requestedOrderId;
        const requestedFromTimestamp = Number(options.fromTimestamp);

        try {
            const stored = await chrome.storage.local.get({
                [ORDER_HISTORY_CURSOR_KEY]: {},
                [ORDER_HISTORY_SETTINGS_KEY]: null
            });
            const cursors = stored[ORDER_HISTORY_CURSOR_KEY] &&
                typeof stored[ORDER_HISTORY_CURSOR_KEY] === "object"
                ? { ...stored[ORDER_HISTORY_CURSOR_KEY] } : {};
            const configuredDays = Number(activeInstance.config.order_history_days);
            const historyDays = Number.isInteger(configuredDays) && configuredDays >= 1 && configuredDays <= 30
                ? configuredDays : ORDER_HISTORY_DEFAULT_DAYS;
            const configuredPageSize = Number(activeInstance.config.order_history_page_size);
            const pageSize = Number.isInteger(configuredPageSize) && configuredPageSize >= 10 && configuredPageSize <= 100
                ? configuredPageSize : ORDER_HISTORY_DEFAULT_PAGE_SIZE;
            const historyWindowMs = historyDays * 24 * 60 * 60 * 1000;
            const previousHistoryDays = Number(stored[ORDER_HISTORY_SETTINGS_KEY]?.days);
            if (!targetOrderId && Number.isInteger(previousHistoryDays) && historyDays > previousHistoryDays) {
                const earliestRequiredCursor = now - historyWindowMs + ORDER_HISTORY_OVERLAP_MS;
                for (const category of ORDER_HISTORY_CATEGORIES) {
                    const cursor = Number(cursors[category]);
                    cursors[category] = Number.isFinite(cursor) && cursor > 0
                        ? Math.min(cursor, earliestRequiredCursor)
                        : earliestRequiredCursor;
                }
                await chrome.storage.local.set({ [ORDER_HISTORY_CURSOR_KEY]: cursors });
            }

            // Run each BYNEX history category independently: a long canceled list must not
            // postpone requests for partlyCompleted and completed.
            const results = await Promise.allSettled(ORDER_HISTORY_CATEGORIES.map(async category => {
                const cursor = Number(cursors[category]);
                const from = targetOrderId
                    ? (
                        Number.isFinite(requestedFromTimestamp) && requestedFromTimestamp > 0
                            ? Math.min(now, Math.floor(requestedFromTimestamp))
                            : now - historyWindowMs
                    )
                    : Math.max(
                        now - historyWindowMs,
                        (Number.isFinite(cursor) && cursor > 0 ? cursor : now - historyWindowMs) -
                            ORDER_HISTORY_OVERLAP_MS
                    );
                const records = await fetchOrderHistoryCategory(
                    token, category, from, now, pageSize, activeInstance
                );
                const selected = targetOrderId
                    ? records.filter(item => String(item?.order?.id ?? "") === targetOrderId)
                    : records;
                if (selected.length > 0) {
                    await uploadOrderHistory(category, selected, activeInstance);
                }
                // Targeted verification never moves background cursors. Each category
                // advances only after its own complete pagination and successful upload.
                if (!targetOrderId && instance === activeInstance && !activeInstance.stopped) {
                    cursors[category] = now;
                    await chrome.storage.local.set({ [ORDER_HISTORY_CURSOR_KEY]: cursors });
                }
                return { category, count: selected.length };
            }));

            const failures = results
                .map((result, index) => ({ result, category: ORDER_HISTORY_CATEGORIES[index] }))
                .filter(item => item.result.status === "rejected");
            for (const failure of failures) {
                bridgeLogger.warn(
                    "История ордеров " + failure.category + ": синхронизация отложена:",
                    failure.result.reason?.message || String(failure.result.reason)
                );
            }
            if (failures.length > 0) {
                throw new Error("Не завершена синхронизация категорий: " +
                    failures.map(item => item.category).join(", "));
            }
            if (!targetOrderId && instance === activeInstance && !activeInstance.stopped) {
                await chrome.storage.local.set({
                    [ORDER_HISTORY_SETTINGS_KEY]: { days: historyDays, pageSize }
                });
            }
            return true;
        } finally {
            activeInstance.orderHistorySyncing = false;
            const nextOrderRequest = activeInstance.pendingOrderHistoryIds?.shift();
            if (nextOrderRequest && instance === activeInstance && !activeInstance.stopped) {
                const nextRequest = typeof nextOrderRequest === "object"
                    ? nextOrderRequest : { orderId: nextOrderRequest };
                Promise.resolve().then(() =>
                    syncOrderHistory(token, activeInstance, nextRequest)
                ).catch(error => bridgeLogger.warn(
                    "Отложенная точечная сверка истории ордера " + nextRequest.orderId + ":",
                    error?.message || String(error)
                ));
            }
        }
    }

    function isValidTransactionAmount(amount) {
        return /^(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/.test(amount) &&
            Number.isFinite(Number(amount)) &&
            Number(amount) > 0;
    }

    async function sendOrderTransactions(orderId, token, endpoint, options = {}) {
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
        if (options.diagnostics) {
            options.diagnostics.exchange_http_status = response.status;
            options.diagnostics.exchange_ok = response.ok;
        }
        if (!response.ok) throw new Error("HTTP " + response.status);
        const transactions = await response.json();
        if (!Array.isArray(transactions)) throw new Error("Некорректный ответ API транзакций");
        if (options.diagnostics) {
            options.diagnostics.transaction_count = transactions.length;
        }

        const normalized = transactions.map((item, index) => {
            if (!item || typeof item !== "object" || item.amount === null || item.amount === undefined) {
                throw new Error("В транзакции отсутствует сумма исполнения");
            }
            const amount = String(item.amount).trim();
            if (!isValidTransactionAmount(amount)) {
                throw new Error("Некорректная сумма исполнения в транзакции");
            }
            const price = String(item.price ?? "").trim();
            const sourceId = item.id ?? item.transactionId ?? item.transaction_id;
            const transactionId = sourceId == null || String(sourceId).trim() === ""
                ? "row:" + index + ":" + String(item.date ?? "") + ":" + amount + ":" + price
                : String(sourceId);
            return {
                id: transactionId,
                amount,
                price,
                fee: String(item.fee ?? "0"),
                feeCurrency: item.feeCurrency ?? item.fee_currency ?? null,
                totalWithoutFee: String(item.totalWithoutFee ?? "0"),
                totalWithFee: String(item.totalWithFee ?? "0"),
                date: item.date ?? null
            };
        });
        if (options.diagnostics) {
            options.diagnostics.transactions = normalized.map(item => ({
                id: item.id, amount: item.amount, price: item.price,
                fee: item.fee, fee_currency: item.feeCurrency
            }));
        }
        const upload = await localFetchLike("/api/orders/transactions", {
            order_id: String(orderId),
            transactions: normalized,
            open_order_absent: options.openOrderAbsent === true
        });
        if (options.diagnostics) {
            options.diagnostics.server_http_status = upload.status;
            options.diagnostics.server_ok = upload.ok;
        }
        if (!upload.ok) throw new Error("Не удалось передать итог ордера: HTTP " + upload.status);
        const uploadResult = await upload.json();
        if (options.diagnostics) {
            options.diagnostics.server_processed = uploadResult?.processed === true;
            options.diagnostics.accepted_transactions =
                uploadResult?.order?.arbitrage_transactions_inserted ?? 0;
            options.diagnostics.received_transactions =
                uploadResult?.order?.arbitrage_transactions_received ?? normalized.length;
        }
        if (!uploadResult || uploadResult.ok !== true || uploadResult.processed !== true) {
            throw new Error(
                uploadResult?.processed === false
                    ? "Сервер не обработал итог ордера"
                    : "Некорректное подтверждение обработки ордера сервером"
            );
        }
        return uploadResult;
    }

    async function verifyOrderCloseByTransactions(orderId, token, activeInstance) {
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
            if (pageOrders === null) throw new Error("Не удалось распознать список открытых ордеров");
            sourceOrders.push(...pageOrders);
            if (pageOrders.length < pageSize) break;
        }
        if (page > 20) throw new Error("Достигнут предел страниц списка открытых ордеров");
        const orders = sourceOrders.map(normalizeOpenOrder).filter(Boolean);
        if (orders.length !== sourceOrders.length) {
            throw new Error("В списке открытых ордеров обнаружены записи неизвестного формата");
        }
        if (orders.some(order => String(order.id) === String(orderId))) return false;
        if (instance !== activeInstance || activeInstance.stopped) {
            throw new Error("Bridge остановлен до точечной проверки отмены");
        }
        const endpoint = new URL(activeInstance.apiUrl);
        endpoint.pathname = endpoint.pathname.replace(
            /\/api\/wallet-balance$/,
            "/api/orders/transactions"
        );
        const result = await sendOrderTransactions(
            orderId, token, endpoint.toString(), { openOrderAbsent: true }
        );
        return result.close_confirmed === true;
    }

    async function pollArbitrageExecutionTransactions() {
        const activeInstance = instance;
        if (!activeInstance || activeInstance.stopped || !activeInstance.apiUrl) return;
        if (activeInstance.arbitrageTransactionsPolling) return;
        activeInstance.arbitrageTransactionsPolling = true;
        let nextDelayMs = 2000;
        let diagnostic = null;
        try {
            const stateResponse = await localFetchLike("/api/arbitrage/active-order", {});
            if (!stateResponse.ok) {
                throw new Error("Не удалось получить активный ордер арбитража: HTTP " + stateResponse.status);
            }
            const state = await stateResponse.json();
            if (state?.active === true && state.order_id != null) {
                diagnostic = {
                    execution_id: state.execution_id,
                    leg_index: state.leg_index,
                    order_id: String(state.order_id),
                    polled_at: new Date().toISOString(),
                    active_order_http_status: stateResponse.status,
                    active_order_server_ok: stateResponse.ok,
                    bridge_state: state.leg_state || null,
                    execution_state: state.execution_state || null,
                    requested_amount: state.requested_amount || null,
                    filled_amount_before: state.filled_amount || "0",
                    remaining_amount_before: state.remaining_amount || state.requested_amount || null
                };
                const rawAuthData = localStorage.getItem("bynex_token");
                if (!rawAuthData) throw new Error("BYNEX token недоступен для проверки арбитражного ордера");
                let authData;
                try {
                    authData = JSON.parse(rawAuthData);
                } catch {
                    throw new Error("Не удалось прочитать BYNEX token");
                }
                const token = typeof authData?.token === "string" ? authData.token : "";
                if (!token) throw new Error("BYNEX token отсутствует");
                if (instance !== activeInstance || activeInstance.stopped) return;
                const transactionEndpoint = new URL(activeInstance.apiUrl);
                transactionEndpoint.pathname = transactionEndpoint.pathname.replace(
                    /\/api\/wallet-balance$/,
                    "/api/orders/transactions"
                );
                // For every newly attached order ID, verify closed-order history
                // immediately. This is especially important for arbitrage legs:
                // they are expected to fill at once and may never appear as open.
                if (state.history_check_required === true) {
                    const historySynced = await syncOrderHistory(
                        token, activeInstance,
                        {
                            orderId: String(state.order_id),
                            fromTimestamp: state.history_from_ms
                        }
                    );
                    if (historySynced === true) {
                        diagnostic.history_checked_at = new Date().toISOString();
                        diagnostic.history_sync_completed = true;
                    }
                }
                const cancelState = state.cancel_operation?.state;
                const shouldVerifyCancellation = state.cancel_requested === true
                    && ["awaiting_verification", "uncertain", "confirmed"].includes(cancelState);
                if (shouldVerifyCancellation) {
                    const closeVerified = await verifyOrderCloseByTransactions(
                        String(state.order_id), token, activeInstance
                    );
                    diagnostic.open_order_absent = closeVerified;
                    if (!closeVerified) {
                        await sendOrderTransactions(
                            String(state.order_id), token, transactionEndpoint.toString(),
                            { diagnostics: diagnostic }
                        );
                    }
                } else {
                    await sendOrderTransactions(
                        String(state.order_id), token, transactionEndpoint.toString(),
                        { diagnostics: diagnostic }
                    );
                }

                const configuredInterval = Number(state.poll_interval_ms);
                const baseInterval = Number.isInteger(configuredInterval)
                    ? Math.min(5000, Math.max(100, configuredInterval))
                    : 500;
                nextDelayMs = shouldVerifyCancellation
                    ? Math.max(1000, baseInterval)
                    : baseInterval;
            }
        } catch (error) {
            if (diagnostic) diagnostic.error = error?.message || String(error);
            bridgeLogger.warn("Ускоренная проверка арбитражного ордера отложена:", error.message);
            nextDelayMs = 1000;
        } finally {
            if (diagnostic && diagnostic.execution_id && Number.isInteger(diagnostic.leg_index)) {
                try {
                    const report = await localFetchLike("/api/arbitrage/poll-diagnostics", {
                        execution_id: diagnostic.execution_id,
                        leg_index: diagnostic.leg_index,
                        order_id: diagnostic.order_id,
                        diagnostics: diagnostic
                    });
                    if (!report.ok) {
                        bridgeLogger.warn("Не удалось сохранить диагностику арбитражного опроса: HTTP " + report.status);
                    }
                } catch (error) {
                    bridgeLogger.warn("Не удалось передать диагностику арбитражного опроса:", error.message);
                }
            }
            activeInstance.arbitrageTransactionsPolling = false;
            if (instance === activeInstance && !activeInstance.stopped) {
                activeInstance.arbitrageTransactionsTimer = setTimeout(
                    pollArbitrageExecutionTransactions, nextDelayMs
                );
            }
        }
    }

    async function pollOrders() {
        const activeInstance = instance;
        if (!activeInstance || activeInstance.stopped || !activeInstance.apiUrl) return;
        if (activeInstance.ordersPolling) {
            activeInstance.ordersPollPending = true;
            return;
        }
        const pollStartedAt = Date.now();
        const previousPollAt = activeInstance.lastOrdersPollAt;
        const actualIntervalMs = previousPollAt === null ? null : pollStartedAt - previousPollAt;
        activeInstance.lastOrdersPollAt = pollStartedAt;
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
            const snapshotResponse = await localFetchLike("/api/orders/snapshot", { orders });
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
                    // The just-uploaded open-order snapshot is authoritative for this
                    // exact check: pendingIds contains orders absent from the fresh list.
                    // Only command-created close operations can be confirmed by the server.
                    await sendOrderTransactions(
                        orderId, token, transactionEndpoint.toString(),
                        { openOrderAbsent: true }
                    );
                } catch (error) {
                    bridgeLogger.warn("Итоговая проверка ордера " + orderId + " отложена:", error.message);
                }
            }

            try {
                await syncOrderHistory(token, activeInstance);
            } catch (historyError) {
                bridgeLogger.warn("История ордеров: синхронизация отложена:", historyError.message);
            }

            const durationMs = Date.now() - pollStartedAt;
            log(
                "Мониторинг ордеров: проверка завершена;",
                "ордеров:", orders.length + ";",
                "ожидают итоговой проверки:", pendingIds.length + ";",
                "фактический интервал:", actualIntervalMs === null
                    ? "первый запуск"
                    : (actualIntervalMs / 1000).toFixed(1) + " сек;",
                "длительность:", durationMs + " мс"
            );
        } catch (error) {
            const durationMs = Date.now() - pollStartedAt;
            bridgeLogger.warn(
                "Мониторинг ордеров: ошибка;",
                error.message,
                "длительность:", durationMs + " мс"
            );
        } finally {
            activeInstance.ordersPolling = false;
            if (activeInstance.ordersPollPending &&
                instance === activeInstance && !activeInstance.stopped) {
                activeInstance.ordersPollPending = false;
                setTimeout(pollOrders, 0);
            }
        }
    }

    function startWhenDomReady(settings, attempt = 0) {
        if (!instance || instance.stopped) return;

        const balanceElement = document.querySelector(BALANCE_SELECTOR);
        const currencyElement = document.querySelector(CURRENCY_SELECTOR);

        if (!balanceElement || !currencyElement) {
            if (attempt >= instance.config.dom_retry_limit) {
                bridgeLogger.error("Не найдены элементы кошелька после " + instance.config.dom_retry_limit + " попыток.");
                return;
            }
            instance.domRetryTimer = setTimeout(
                () => startWhenDomReady(settings, attempt + 1),
                instance.config.dom_retry_ms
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
        }, instance.config.connection_heartbeat_ms);
        sendExtendedBalances();
        instance.extendedBalancesTimer = setInterval(
            sendExtendedBalances, instance.config.extended_balances_interval_ms
        );
        pollOrders();
        instance.ordersTimer = setInterval(
            pollOrders, instance.config.orders_interval_ms
        );
        pollArbitrageExecutionTransactions();

        log("Bridge запущен. Перезагрузка страницы — каждые " +
            instance.config.reload_interval_minutes + " минут.");
    }

    async function startBridge() {
        const requestId = ++startRequestId;
        const previousConfig = instance && !instance.stopped ? instance.config : null;
        const settings = await chrome.storage.local.get({
            enabled: false,
            apiUrl: "",
            bridgeConfig: null
        });
        if (requestId !== startRequestId) return;
        if (!settings.enabled) {
            stopBridge();
            return;
        }

        stopBridge();
        const suppliedConfig = settings.bridgeConfig?.settings || {};
        const bridgeConfig = { ...DEFAULT_BRIDGE_CONFIG };
        for (const key of Object.keys(DEFAULT_BRIDGE_CONFIG)) {
            const value = suppliedConfig[key];
            if (Number.isInteger(value)) bridgeConfig[key] = value;
        }
        instance = {
            stopped: false,
            config: bridgeConfig,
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
            arbitrageTransactionsTimer: null,
            arbitrageTransactionsPolling: false,
            ordersPolling: false,
            ordersPollPending: false,
            orderHistorySyncing: false,
            lastOrdersPollAt: null,
            connectionHeartbeatTimer: null
        };

        const configChanged = previousConfig !== null &&
            JSON.stringify(previousConfig) !== JSON.stringify(bridgeConfig);
        if (previousConfig === null || configChanged) {
            logAppliedBridgeConfig(
                bridgeConfig,
                settings.bridgeConfig?.revision,
                configChanged
            );
        }

        startWhenDomReady(settings);
    }

    async function executeBridgeCommandOnce(command) {
        const startedAt = new Date().toISOString();
        const started = performance.now();
        setCommandStage(command, "Проверка диагностического ping");
        if (command?.command_type === "diagnostics.ping" &&
            (!command.params || Object.keys(command.params).length === 0)) {
            return {
                ok: true,
                started_at: startedAt,
                duration_ms: Math.max(0, Math.round(performance.now() - started)),
                result: {
                    page_present: true,
                    bridge_running: !!instance && !instance.stopped,
                    document_ready_state: document.readyState,
                    wallet_balance_element_present: !!document.querySelector(BALANCE_SELECTOR),
                    wallet_currency_element_present: !!document.querySelector(CURRENCY_SELECTOR),
                    checked_at: new Date().toISOString()
                }
            };
        }
        const commandType = command?.command_type;
        if (commandType === "orders.balance" || commandType === "orders.place") {
            setCommandStage(command, "Начало обработки команды");
            const params = command.params || {};
            const pair = String(params.pair || "").toUpperCase();
            setCommandStage(command, "Проверка пары и срока действия команды");
            const pairParts = pair.split("-");
            const supportedPairs = new Set([
                "USDT-BYN", "USDT-USD", "ETH-USDT", "ETH-BYN", "ETH-USD",
                "LTC-USDT", "LTC-BYN", "LTC-USD", "BTC-USDT", "BTC-BYN",
                "BTC-USD", "SOL-USDT", "SOL-BYN", "SOL-USD"
            ]);
            if (!supportedPairs.has(pair) || pairParts.length !== 2) {
                return { ok: false, error: "unsupported_pair" };
            }
            if (command.expires_at && Date.parse(command.expires_at) <= Date.now()) {
                return { ok: false, error: "command_expired" };
            }
            const activeInstance = instance;
            if (!activeInstance || activeInstance.stopped) {
                return { ok: false, error: "bridge_not_running" };
            }
            setCommandStage(command, "Проверка авторизации BYNEX");
            let authData;
            try {
                authData = JSON.parse(localStorage.getItem("bynex_token") || "null");
            } catch {
                return { ok: false, error: "invalid_auth_data" };
            }
            const token = typeof authData?.token === "string" ? authData.token : "";
            if (!token) return { ok: false, error: "auth_token_unavailable" };

            const [base, quote] = pairParts;
            setCommandStage(command, "GET balance: ожидание ответа BYNEX для " + pair);
            const balanceResult = await fetchTextWithTimeout(
                "https://bynex.io/trading/ru/api/balance/extended/currency/" +
                    encodeURIComponent(base) + "," + encodeURIComponent(quote),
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
                },
                15000,
                "balance_api"
            );
            const balanceResponse = balanceResult.response;
            setCommandStage(command, "GET balance: получен HTTP " + balanceResponse.status + ", тело ответа прочитано");
            if (!balanceResponse.ok) {
                return {
                    ok: false,
                    error: balanceResponse.status === 401 || balanceResponse.status === 403
                        ? "auth_token_unavailable" : "balance_api_http_" + balanceResponse.status
                };
            }
            setCommandStage(command, "GET balance: разбор JSON");
            let balanceRows;
            try {
                balanceRows = JSON.parse(balanceResult.text);
            } catch {
                return { ok: false, error: "invalid_balance_json" };
            }
            if (!Array.isArray(balanceRows)) {
                return { ok: false, error: "invalid_balance_response" };
            }
            const baseRow = balanceRows.find(item =>
                String(item?.currency || "").toUpperCase() === base
            );
            const quoteRow = balanceRows.find(item =>
                String(item?.currency || "").toUpperCase() === quote
            );
            if (!baseRow || !quoteRow) {
                return { ok: false, error: "pair_balance_missing" };
            }
            setCommandStage(command, "GET balance: найдены валюты BASE и QUOTE");
            const availableBase = Number(baseRow.balance);
            const availableQuote = Number(quoteRow.balance);
            if (!Number.isFinite(availableBase) || !Number.isFinite(availableQuote) ||
                availableBase < 0 || availableQuote < 0) {
                return { ok: false, error: "invalid_available_balance" };
            }

            setCommandStage(command, "Баланс получен; проверка параметров ордера");
            if (commandType === "orders.balance") {
                if (!["manual", "arbitrage"].includes(params.source)) {
                    return { ok: false, error: "invalid_balance_source" };
                }
                return {
                    ok: true,
                    started_at: startedAt,
                    duration_ms: Math.max(0, Math.round(performance.now() - started)),
                    result: {
                        pair,
                        base_currency: base,
                        quote_currency: quote,
                        available_base: String(baseRow.balance),
                        available_quote: String(quoteRow.balance)
                    }
                };
            }

            if (params.exchange_name !== "Bynex" ||
                !["BUY", "SELL"].includes(params.side) ||
                !["manual", "server_trigger"].includes(params.source) ||
                typeof params.request_id !== "string" ||
                params.request_id !== command.command_id) {
                return { ok: false, error: "invalid_order_parameters" };
            }
            const price = Number(params.price);
            const baseAmountText = String(params.base_amount ?? "");
            const baseAmount = Number(baseAmountText);
            const takerFee = Number(params.taker_fee);
            const priceDecimals = Number(params.price_decimals);
            const minimumBaseAmount = Number(params.min_base_amount);
            const amountDecimals = { ETH: 8, LTC: 8, BTC: 8, SOL: 8 }[base];
            if (!Number.isFinite(price) || price <= 0 ||
                !/^(?:0|[1-9]\d*)(?:\.\d+)?$/.test(baseAmountText) ||
                (amountDecimals != null && (baseAmountText.split(".")[1] || "").length > amountDecimals) ||
                !Number.isFinite(baseAmount) || baseAmount <= 0 ||
                !Number.isFinite(takerFee) || takerFee < 0 || takerFee >= 1 ||
                !Number.isInteger(priceDecimals) || priceDecimals < 0 || priceDecimals > 10 ||
                !Number.isFinite(minimumBaseAmount) || minimumBaseAmount <= 0 ||
                !/^\d+(?:\.\d+)?$/.test(String(params.price)) ||
                (String(params.price).split(".")[1] || "").length > priceDecimals) {
                return { ok: false, error: "invalid_order_precision_or_amount" };
            }

            setCommandStage(command, "Проверка суммы, комиссии и доступного остатка");
            if (params.side === "BUY") {
                if (params.amount_currency !== quote) {
                    return { ok: false, error: "invalid_buy_amount_currency" };
                }
                const quoteCost = baseAmount * price * (1 + takerFee);
                if (quoteCost > availableQuote + Math.max(1e-10, availableQuote * 1e-12)) {
                    return { ok: false, error: "insufficient_quote_balance" };
                }
            } else {
                if (params.amount_currency !== base) {
                    return { ok: false, error: "invalid_sell_amount_currency" };
                }
                if (baseAmount > availableBase + Math.max(1e-10, availableBase * 1e-12)) {
                    return { ok: false, error: "insufficient_base_balance" };
                }
            }
            if (baseAmount < minimumBaseAmount) {
                return { ok: false, error: "below_minimum_order_amount" };
            }

            setCommandStage(command, "Проверки пройдены; подготовка POST /api/order");
            const orderPayload = {
                amount: baseAmount,
                currencyPair: pair,
                orderType: params.side === "BUY" ? "buyLimitOrder" : "sellLimitOrder",
                price
            };
            let createResponse;
            let responseText = "";
            try {
                setCommandStage(command, "Отправка POST /api/order");
                const createResult = await fetchTextWithTimeout(
                    "https://bynex.io/trading/ru/api/order",
                    {
                        method: "POST",
                        headers: {
                            "Accept": "application/json, text/plain, */*",
                            "Authorization": "Bearer " + token,
                            "Content-Type": "application/json"
                        },
                        body: JSON.stringify(orderPayload),
                        referrer: "https://bynex.io/trading/ru/" +
                            base.toLowerCase() + "/" + quote.toLowerCase(),
                        mode: "cors",
                        credentials: "include",
                        cache: "no-store"
                    },
                    20000,
                    "order_post"
                );
                createResponse = createResult.response;
                responseText = createResult.text;
                setCommandStage(command, "POST /api/order: получен HTTP " + createResponse.status + ", тело ответа прочитано");
            } catch (error) {
                // POST may have reached BYNEX. Never retry it automatically.
                return {
                    ok: true,
                    started_at: startedAt,
                    duration_ms: Math.max(0, Math.round(performance.now() - started)),
                    result: {
                        outcome: "uncertain",
                        reason: "post_transport_error",
                        message: String(error?.message || error).slice(0, 250)
                    }
                };
            }

            setCommandStage(command, "Разбор ответа POST /api/order");
            let createData = null;
            try { createData = responseText ? JSON.parse(responseText) : null; } catch {}
            if (!createResponse.ok) {
                return {
                    ok: true,
                    started_at: startedAt,
                    duration_ms: Math.max(0, Math.round(performance.now() - started)),
                    result: {
                        outcome: createResponse.status >= 500 ? "uncertain" : "rejected",
                        http_status: createResponse.status,
                        reason: createResponse.status >= 500 ? "bynex_server_error" : "bynex_rejected",
                        message: String(createData?.message || createData?.error || responseText || "BYNEX отклонил ордер").slice(0, 500)
                    }
                };
            }
            const orderId = createData?.id == null ? "" : String(createData.id);
            if (!/^\d{1,80}$/.test(orderId)) {
                return {
                    ok: true,
                    started_at: startedAt,
                    duration_ms: Math.max(0, Math.round(performance.now() - started)),
                    result: { outcome: "uncertain", reason: "missing_order_id" }
                };
            }

            // A successful BYNEX placement response with a valid ID is the
            // placement confirmation. For server-triggered arbitrage, do not
            // look for the order in the open list: the limit order is expected
            // to execute immediately and may already be in closed-order history.
            const serverTriggered = params.source === "server_trigger";
            if (serverTriggered) {
                setCommandStage(command, "BYNEX вернул ID; передача ID серверу для проверки истории исполнения");
                return {
                    ok: true,
                    started_at: startedAt,
                    duration_ms: Math.max(0, Math.round(performance.now() - started)),
                    result: {
                        outcome: "confirmed",
                        order_id: orderId,
                        pair,
                        side: params.side,
                        amount: baseAmountText,
                        price: String(price),
                        confirmation_source: "bynex_placement_response"
                    }
                };
            }

            // Manual placement keeps its open-order snapshot refresh, while
            // the exchange ID itself is already known from the POST response.
            setCommandStage(command, "POST успешен; обновление списка открытых ордеров");
            let found = false;
            let verificationError = null;
            try {
                for (let attempt = 0; attempt < 3 && !found; attempt += 1) {
                    if (attempt > 0) {
                        await new Promise(resolve => setTimeout(resolve, 400));
                    }
                    const listResult = await fetchTextWithTimeout(
                        "https://bynex.io/trading/ru/api/order/list/trading?page=1&pageSize=25&status=confirmed&status=notConfirmed",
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
                        },
                        10000,
                        "open_orders"
                    );
                    const listResponse = listResult.response;
                    if (!listResponse.ok) throw new Error("open_orders_http_" + listResponse.status);
                    let listPayload;
                    try { listPayload = JSON.parse(listResult.text); }
                    catch { throw new Error("invalid_open_orders_json"); }
                    const openOrders = extractOrderList(listPayload);
                    if (openOrders === null) throw new Error("invalid_open_orders_response");
                    found = openOrders.some(item => String(item?.id ?? "") === orderId);
                }
            } catch (error) {
                verificationError = String(error?.message || error).slice(0, 250);
            }

            if (found) {
                try {
                    await pollOrders();
                } catch (error) {
                    bridgeLogger.warn(
                        "Ордер найден в открытых ордерах, но снимок не обновлён:",
                        error?.message || String(error)
                    );
                }
            }

            setCommandStage(command, found ? "Ордер найден в открытых ордерах" : "ID получен; ордер не найден в открытом списке");
            return {
                ok: true,
                started_at: startedAt,
                duration_ms: Math.max(0, Math.round(performance.now() - started)),
                result: {
                    // Never discard a valid ID because a later open-order
                    // snapshot did not contain it (it may already be closed).
                    outcome: "confirmed",
                    order_id: orderId,
                    pair,
                    side: params.side,
                    amount: baseAmountText,
                    price: String(price),
                    open_order_found: found,
                    verification_error: verificationError
                }
            };
        }

        setCommandStage(command, "Проверка параметров отмены ордера");
        if (command?.command_type !== "orders.cancel" ||
            command.params?.exchange_name !== "Bynex" ||
            typeof command.params?.order_id !== "string" ||
            !/^\d{1,80}$/.test(command.params.order_id) ||
            !["manual", "monitor_event", "arbitrage"].includes(command.params.source)) {
            return { ok: false, error: "command_not_allowed" };
        }
        if (command.expires_at && Date.parse(command.expires_at) <= Date.now()) {
            setCommandStage(command, "Команда отмены отклонена: срок действия истёк");
            return { ok: false, error: "command_expired" };
        }
        const activeInstance = instance;
        if (!activeInstance || activeInstance.stopped) {
            return { ok: false, error: "bridge_not_running" };
        }

        setCommandStage(command, "Проверка авторизации BYNEX для отмены");
        let authData;
        try {
            authData = JSON.parse(localStorage.getItem("bynex_token") || "null");
        } catch {
            return { ok: false, error: "invalid_auth_data" };
        }
        const token = typeof authData?.token === "string" ? authData.token : "";
        if (!token) return { ok: false, error: "auth_token_unavailable" };

        const orderId = command.params.order_id;
        let deleteStatus = null;
        let deleteError = null;
        try {
            setCommandStage(command, "DELETE /api/order: отправка запроса отмены");
            const response = await fetch(
                "https://bynex.io/trading/ru/api/order/" + encodeURIComponent(orderId),
                {
                    method: "DELETE",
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
            deleteStatus = response.status;
            setCommandStage(command, "DELETE /api/order: получен HTTP " + deleteStatus);
        } catch (error) {
            deleteError = String(error?.message || error).slice(0, 300);
            setCommandStage(command, "DELETE /api/order: ошибка транспорта; результат требует сверки");
        }

        let fastVerificationCompleted = false;
        let fastVerificationError = null;
        if (!deleteError && deleteStatus === 202) {
            try {
                setCommandStage(command, "Проверка отсутствия ордера в свежем списке BYNEX");
                fastVerificationCompleted = await verifyOrderCloseByTransactions(
                    orderId, token, activeInstance
                );
            } catch (error) {
                fastVerificationError = String(error?.message || error).slice(0, 300);
                setCommandStage(command, "Проверка отмены отложена: " + fastVerificationError);
            }
        }

        // If the order is still open, the next regular poll will retry the
        // targeted transaction check after a fresh open-order snapshot.
        // Full history synchronization remains on its independent background cycle.
        const historySyncCompleted = false;
        const historySyncError = null;
        setCommandStage(
            command,
            deleteError
                ? "Запрос отмены не получил подтверждённый ответ; требуется сверка"
                : fastVerificationCompleted
                    ? "Отмена подтверждена проверкой BYNEX"
                    : "Запрос отмены отправлен; ожидается подтверждение"
        );

        return {
            ok: true,
            started_at: startedAt,
            duration_ms: Math.max(0, Math.round(performance.now() - started)),
            result: {
                outcome: deleteError ? "uncertain" : "request_sent",
                order_id: orderId,
                delete_http_status: deleteStatus,
                delete_error: deleteError,
                fast_verification_completed: fastVerificationCompleted === true,
                fast_verification_error: fastVerificationError,
                history_sync_completed: historySyncCompleted === true,
                history_sync_error: historySyncError,
                history_confirmation_required: fastVerificationCompleted !== true
            }
        };
    }


function executeBridgeCommand(command) {
    const commandId = command?.command_id;

    if (typeof commandId !== "string" ||
        commandId.length === 0 || commandId.length > 128) {
        return executeBridgeCommandOnce(command);
    }

    if (commandResults.has(commandId)) {
        return Promise.resolve(commandResults.get(commandId));
    }

    const existing = commandExecutions.get(commandId);
    if (existing) return existing;

    const execution = Promise.resolve()
        .then(() => executeBridgeCommandOnce(command))
        .then(result => {
            commandResults.set(commandId, result);

            while (commandResults.size > MAX_COMMAND_RESULTS) {
                const oldestId = commandResults.keys().next().value;
                commandResults.delete(oldestId);
            }

            return result;
        })
        .finally(() => {
            if (commandExecutions.get(commandId) === execution) {
                commandExecutions.delete(commandId);
            }
        });

    // Запись выполняется до запуска executeBridgeCommandOnce.
    commandExecutions.set(commandId, execution);

    return execution;
}


    chrome.runtime.onMessage.addListener((message, sender, sendResponse) => {
        if (message?.type === "BYNEX_COMMAND") {
            if (sender?.id !== chrome.runtime.id) {
                sendResponse({ ok: false, error: "sender_not_allowed" });
                return;
            }
            const command = message.command;
            const commandId = String(command?.command_id || "unknown");
            setCommandStage(command, "Команда получена обработчиком Bridge");
            executeBridgeCommand(command)
                .then(result => {
                    const stage = commandStages.get(commandId) || "этап не определён";
                    if (result?.ok === false) {
                        bridgeLogger.error("Команда Bridge отклонена:", {
                            command_type: command?.command_type,
                            command_id: commandId,
                            stage,
                            error: result.error || "unknown_error"
                        });
                    } else {
                        bridgeLogger.info("Команда Bridge завершена:", {
                            command_type: command?.command_type,
                            command_id: commandId,
                            stage,
                            outcome: result?.result?.outcome || (result?.ok ? "ok" : "unknown"),
                            duration_ms: result?.duration_ms
                        });
                    }
                    sendResponse({ ...result, diagnostic_stage: stage });
                })
                .catch(error => {
                    const stage = commandStages.get(commandId) || "этап не определён";
                    bridgeLogger.error("Исключение при выполнении команды Bridge:", {
                        command_type: command?.command_type,
                        command_id: commandId,
                        stage,
                        error: String(error?.stack || error?.message || error).slice(0, 2000)
                    });
                    sendResponse({
                        ok: false,
                        error: String(error?.message || error).slice(0, 300),
                        diagnostic_stage: stage
                    });
                });
            return true;
        }
        if (message?.type === "BYNEX_START") startBridge();
        if (message?.type === "BYNEX_STOP") stopBridge();
        if (message?.type === "BYNEX_CONFIG_UPDATED") startBridge();
    });

    // Защита от повторного исполнения скрипта в одном документе.
    if (window[INSTANCE_KEY]?.stop) {
        window[INSTANCE_KEY].stop();
    }
    window[INSTANCE_KEY] = { stop: stopBridge };

    startBridge();
})();
