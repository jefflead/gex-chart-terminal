"use strict";

const assert = require("node:assert/strict");
const test = require("node:test");
const OrderFlow = require("./order_flow.js");

const bar = (time, open, high, low, close, volume) => ({ time, open, high, low, close, volume });

test("Order Flow HUD is hidden by default", () => {
  assert.equal(OrderFlow.DEFAULTS.showHUD, false);
  assert.equal(OrderFlow.normalizeSettings({}).showHUD, false);
  assert.equal(OrderFlow.normalizeSettings({ showHUD: true }).showHUD, true);
});

test("Order Flow visual extras are off by default", () => {
  assert.equal(OrderFlow.DEFAULTS.candOn, false);
  assert.equal(OrderFlow.DEFAULTS.lineGlow, false);
  assert.equal(OrderFlow.DEFAULTS.markOn, false);
  const settings = OrderFlow.normalizeSettings({});
  assert.equal(settings.candOn, false);
  assert.equal(settings.lineGlow, false);
  assert.equal(settings.markOn, false);
});

test("splits volume from the close location exactly like the Pine formula", () => {
  const state = OrderFlow.compute([bar(1, 12, 20, 10, 17.5, 100)], {}, { mintick: 0.25 });
  assert.equal(state.buyVol[0], 75);
  assert.equal(state.sellVol[0], 25);
  assert.equal(state.delta[0], 50);
  assert.equal(state.buyShare[0], 75);
});

test("session reset applies only to intraday bars", () => {
  const bars = [
    bar(1, 10, 20, 0, 15, 100),
    bar(2, 10, 20, 0, 15, 100),
    bar(3, 10, 20, 0, 15, 100),
  ];
  const keys = ["2026-08-31", "2026-08-31", "2026-09-01"];
  const intraday = OrderFlow.compute(bars, { cvdReset: "Session" }, { getSessionKey: (_, i) => keys[i], isIntraday: true });
  const daily = OrderFlow.compute(bars, { cvdReset: "Session" }, { getSessionKey: (_, i) => keys[i], isIntraday: false });
  assert.deepEqual(intraday.cvd, [50, 100, 50]);
  assert.deepEqual(daily.cvd, [50, 100, 150]);
});

test("week reset uses the trading-day week", () => {
  const bars = [bar(1, 10, 20, 0, 15, 100), bar(2, 10, 20, 0, 15, 100)];
  const keys = ["2026-08-30", "2026-08-31"];
  const state = OrderFlow.compute(bars, { cvdReset: "Week" }, { getSessionKey: (_, i) => keys[i] });
  assert.deepEqual(state.cvd, [50, 50]);
});

test("ATR uses Pine-compatible RMA seeding", () => {
  const values = Array.from({ length: 15 }, (_, i) => i + 1);
  const out = OrderFlow.rma(values, 14);
  assert.equal(out[12], Number.NaN);
  assert.equal(out[13], 7.5);
  assert.equal(out[14], (15 + 7.5 * 13) / 14);
});

test("absorption requires heavy volume and a small body", () => {
  const bars = Array.from({ length: 20 }, (_, i) => bar(i, 100, 105, 95, 101, 100));
  bars.push(bar(20, 100, 105, 95, 100.1, 200));
  const state = OrderFlow.compute(bars, { absMult: 1.8, absBody: 0.35 }, { confirmedCount: bars.length });
  assert.equal(state.absorption[20], true);
  assert.equal(state.events.at(-1).kind, "absorption");
});

test("divergence is emitted only after the right-hand pivot is confirmed", () => {
  const highs = [5, 6, 7, 10, 7, 6, 7, 8, 9, 12, 9, 8];
  const bars = highs.map((high, i) => {
    const low = high - 4;
    const close = i <= 3 ? high : low;
    return bar(i, (high + low) / 2, high, low, close, i <= 3 ? 100 : 80);
  });
  const settings = { divLen: 3, cvdReset: "None", absMult: 5 };
  const pending = OrderFlow.compute(bars, settings, { confirmedCount: 12 });
  const confirmedBars = bars.concat([bar(12, 7, 8, 4, 5, 80)]);
  const confirmed = OrderFlow.compute(confirmedBars, settings, { confirmedCount: 13 });
  assert.equal(pending.events.some((event) => event.kind === "bearDiv"), false);
  const event = confirmed.events.find((item) => item.kind === "bearDiv");
  assert.equal(event.barIndex, 9);
  assert.equal(event.confirmedAt, 12);
});
