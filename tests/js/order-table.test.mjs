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
const helperEnd = script.indexOf("function orderStatusClass", helperStart);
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

test("order volumes use currency display precision while BTC retains source decimals", () => {
    assert.equal(context.orderVolumeFormat("1.23456", "ETH-USDT"), "1,2346");
    assert.equal(context.orderVolumeFormat("1.23456", "LTC-USDT"), "1,235");
    assert.equal(context.orderVolumeFormat("1.239", "USDT-USD"), "1,24");
    assert.equal(
        context.orderVolumeFormat("0.123456789123456789", "BTC-USDT"),
        "0,123456789123456789"
    );
});
