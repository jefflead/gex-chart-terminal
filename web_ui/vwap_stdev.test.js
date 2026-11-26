"use strict";

const assert = require("node:assert/strict");
const test = require("node:test");
const VwapBands = require("./vwap_stdev.js");

const bar = (time, high, low, volume) => ({ time, high, low, volume });

test("calculates VWAP from hl2 with volume weighting", () => {
  const bars = [bar(1, 12, 8, 1), bar(2, 22, 18, 3)];
  const state = VwapBands.compute(bars, {}, { getDayKey: () => "2026-09-01" });
  assert.equal(state.vwap[0], 10);
  assert.equal(state.vwap[1], 17.5);
  assert.equal(state.dev[1], Math.sqrt(18.75));
});

test("resets all cumulative sums on a new daily session", () => {
  const bars = [bar(1, 12, 8, 1), bar(2, 22, 18, 3), bar(3, 32, 28, 2)];
  const keys = ["2026-09-01", "2026-09-01", "2026-09-02"];
  const state = VwapBands.compute(bars, {}, { getDayKey: (_, i) => keys[i] });
  assert.equal(state.vwap[2], 30);
  assert.equal(state.dev[2], 0);
});

test("holds the previous session closing VWAP throughout the next session", () => {
  const bars = [bar(1, 12, 8, 1), bar(2, 22, 18, 3), bar(3, 32, 28, 2), bar(4, 42, 38, 2)];
  const keys = ["A", "A", "B", "B"];
  const state = VwapBands.compute(bars, { showPrevVWAP: true }, { getDayKey: (_, i) => keys[i] });
  assert.equal(state.prevVwap[0], Number.NaN);
  assert.equal(state.prevVwap[2], 17.5);
  assert.equal(state.prevVwap[3], 17.5);
});

test("uses every supplied asymmetric deviation multiplier", () => {
  const bars = [bar(1, 12, 8, 1), bar(2, 22, 18, 1)];
  const settings = {
    devUp1: 1, devDn1: 2, devUp2: 3, devDn2: 4,
    devUp3: 5, devDn3: 6, devUp4: 7, devDn4: 8,
    devUp5: 9, devDn5: 10, showDv4: true, showDv5: true,
  };
  const state = VwapBands.compute(bars, settings, { getDayKey: () => "A" });
  assert.equal(state.vwap[1], 15);
  assert.equal(state.dev[1], 5);
  assert.deepEqual(state.upper.map((group) => group[1]), [20, 30, 40, 50, 60]);
  assert.deepEqual(state.lower.map((group) => group[1]), [5, -5, -15, -25, -35]);
});

test("scale bounds follow the outermost enabled group", () => {
  const bars = [bar(1, 12, 8, 1), bar(2, 22, 18, 1)];
  const state = VwapBands.compute(bars, { showDv4: false, showDv5: false }, { getDayKey: () => "A" });
  assert.equal(state.scaleUpper[1], state.upper[2][1]);
  assert.equal(state.scaleLower[1], state.lower[2][1]);
});

test("volume anchor selects the newest maximum-volume bar inside the lookback", () => {
  const bars = [
    bar(1, 10, 10, 1),
    bar(2, 10, 10, 9),
    bar(3, 10, 10, 2),
    bar(4, 10, 10, 9),
  ];
  assert.equal(VwapBands.findVolumeAnchorIndex(bars, 4), 3);
  assert.equal(VwapBands.findVolumeAnchorIndex(bars, 2), 3);
});

test("volume anchoring starts at 15 minutes and includes every larger supported interval", () => {
  assert.equal(VwapBands.usesVolumeAnchor("5m"), false);
  assert.equal(VwapBands.usesVolumeAnchor("15m"), true);
  assert.equal(VwapBands.usesVolumeAnchor("30m"), true);
  assert.equal(VwapBands.usesVolumeAnchor("1h"), true);
  assert.equal(VwapBands.usesVolumeAnchor("4h"), true);
  assert.equal(VwapBands.usesVolumeAnchor("1D"), true);
});

test("volume-anchored VWAP starts at the anchor and continues across daily sessions", () => {
  const bars = [
    bar(1, 5, 5, 2),
    bar(2, 10, 10, 1),
    bar(3, 20, 20, 3),
  ];
  const result = VwapBands.compute(bars, {}, {
    anchorIndex: 1,
    getDayKey: (_bar, index) => index < 2 ? "2026-01-01" : "2026-01-02",
  });
  assert.equal(result.volumeAnchored, true);
  assert.equal(result.anchorIndex, 1);
  assert.ok(Number.isNaN(result.vwap[0]));
  assert.equal(result.vwap[1], 10);
  assert.equal(result.vwap[2], 17.5);
  assert.ok(result.dev[2] > 0);
  assert.ok(result.prevVwap.every(Number.isNaN));
});
