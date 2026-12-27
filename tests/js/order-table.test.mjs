import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

const html = readFileSync(new URL("../../index.html", import.meta.url), "utf8");
const scriptMatch = html.match(/<script\b[^>]*>([\s\S]*?)<\/script>/i);

assert.ok(scriptMatch, "index.html must contain an inline script");
const script = scriptMatch[1];

test("index.html inline JavaScript parses", () => {
    assert.doesNotThrow(() => new vm.Script(script));
});

const helperStart = script.indexOf("function orderFormat(value)");
const helperEnd = script.indexOf("function updateOrdersPairOptions", helperStart);
assert.ok(helperStart >= 0 && helperEnd > helperStart, "order formatting and queue helpers must exist");

const helpers = script.slice(helperStart, helperEnd);
const context = {};
vm.runInNewContext(helpers, context);

test("buy queue metrics use best Bid and sum only higher Bid levels", () => {
    const result = context.calculateOrderQueueMetrics(
        { side: "Покупка", price: "100" },
        { bids: [
            { price: "102", volume: "1.25" },
            { price: "100", volume: "8" },
            { price: "99", volume: "3" }
        ], asks: [] }
    );
    assert.deepEqual(JSON.parse(JSON.stringify(result)), {
        bestPrice: 102,
        volumeAhead: 1.25
    });
});

test("sell queue metrics use best Ask and sum only lower Ask levels", () => {
    const result = context.calculateOrderQueueMetrics(
        { side: "Продажа", price: "100" },
        { bids: [], asks: [
            { price: "98", volume: "2.5" },
            { price: "100", volume: "8" },
            { price: "101", volume: "3" }
        ] }
    );
    assert.deepEqual(JSON.parse(JSON.stringify(result)), {
        bestPrice: 98,
        volumeAhead: 2.5
    });
});

test("order volume keeps BTC source precision while volume ahead uses eight decimals", () => {
    assert.equal(context.orderVolumeFormat("1.23456", "ETH-USDT"), "1,2346");
    assert.equal(context.orderVolumeFormat("1.23456", "LTC-USDT"), "1,235");
    assert.equal(context.orderVolumeFormat("1.239", "USDT-USD"), "1,24");
    assert.equal(
        context.orderVolumeFormat("0.123456789123456789", "BTC-USDT"),
        "0,123456789123456789"
    );
    assert.equal(
        context.orderAheadVolumeFormat("0.123456789123456789", "BTC-USDT"),
        "0,12345679"
    );
});

test("order side indicators are rotated horizontally while retaining side colors", () => {
    assert.match(html, /\\.order-side-icon \\{ transform:rotate\\(-90deg\\); \\}/);
    assert.match(html, /\\.order-side-icon\\.buy \\{ color:#36d69a/);
    assert.match(html, /\\.order-side-icon\\.sell \\{ color:#ff7373/);
});

test("order side uses green buy and red sell symbols without text labels", () => {
    assert.deepEqual(
        JSON.parse(JSON.stringify(context.orderSideInfo("Покупка"))),
        { symbol:"▲", label:"Покупка", className:"buy" }
    );
    assert.deepEqual(
        JSON.parse(JSON.stringify(context.orderSideInfo("SELL"))),
        { symbol:"▼", label:"Продажа", className:"sell" }
    );
});

test("partially filled open order has a short status label", () => {
    assert.equal(
        context.orderStatusLabel({ state:"partially_filled_open" }, false),
        "Частично открыт"
    );
});

test("order table columns follow the requested order", () => {
    const table = html.match(/<table class="orders-table">([\s\S]*?)<\/table>/i);
    assert.ok(table);
    const labels = ["Цена", "Объём", "Лучшая цена", "Объём впереди"];
    let previous = -1;
    for (const label of labels) {
        const position = table[1].indexOf(label);
        assert.ok(position > previous, label + " must follow the previous column");
        previous = position;
    }
});

test("calculation and execution history use separate table bodies", () => {
    assert.match(html, /id="historyTableBody"/);
    assert.match(html, /id="executionHistoryTableBody"/);
    assert.ok(html.indexOf('id="historyPageSize"') > html.indexOf('id="historyTableBody"'));
    assert.match(script, /item\.is_current === true && Number\(item\.profit\) > 0/);
});
