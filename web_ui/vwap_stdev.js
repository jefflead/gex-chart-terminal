(function (root, factory) {
  const api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.VwapStdevBands = api;
})(typeof globalThis !== "undefined" ? globalThis : this, function () {
  "use strict";

  const DEFAULTS = Object.freeze({
    devUp1: 1.28,
    devDn1: 1.28,
    devUp2: 2.01,
    devDn2: 2.01,
    devUp3: 2.51,
    devDn3: 2.51,
    devUp4: 3.09,
    devDn4: 3.09,
    devUp5: 4.01,
    devDn5: 4.01,
    showDv2: true,
    showDv3: true,
    showDv4: false,
    showDv5: false,
    showPrevVWAP: false,
  });
  const VOLUME_ANCHORED_INTERVALS = new Set(["15m", "30m", "1h", "4h", "1d"]);

  const finite = (value, fallback = NaN) => {
    const number = Number(value);
    return Number.isFinite(number) ? number : fallback;
  };

  const clamp = (value, low, high) => Math.min(high, Math.max(low, value));
  const usesVolumeAnchor = (interval) => VOLUME_ANCHORED_INTERVALS.has(String(interval || "").trim().toLowerCase());

  const normalizeSettings = (raw) => {
    const value = raw && typeof raw === "object" ? raw : {};
    const multiplier = (name) => clamp(finite(value[name], DEFAULTS[name]), 0, 20);
    return {
      devUp1: multiplier("devUp1"),
      devDn1: multiplier("devDn1"),
      devUp2: multiplier("devUp2"),
      devDn2: multiplier("devDn2"),
      devUp3: multiplier("devUp3"),
      devDn3: multiplier("devDn3"),
      devUp4: multiplier("devUp4"),
      devDn4: multiplier("devDn4"),
      devUp5: multiplier("devUp5"),
      devDn5: multiplier("devDn5"),
      showDv2: value.showDv2 === undefined ? DEFAULTS.showDv2 : !!value.showDv2,
      showDv3: value.showDv3 === undefined ? DEFAULTS.showDv3 : !!value.showDv3,
      showDv4: value.showDv4 === undefined ? DEFAULTS.showDv4 : !!value.showDv4,
      showDv5: value.showDv5 === undefined ? DEFAULTS.showDv5 : !!value.showDv5,
      showPrevVWAP: value.showPrevVWAP === undefined ? DEFAULTS.showPrevVWAP : !!value.showPrevVWAP,
    };
  };

  const defaultDayKey = (seconds, offsetMinutes) => {
    const date = new Date(finite(seconds, 0) * 1000 + finite(offsetMinutes, 0) * 60000);
    const year = date.getUTCFullYear();
    const month = String(date.getUTCMonth() + 1).padStart(2, "0");
    const day = String(date.getUTCDate()).padStart(2, "0");
    return `${year}-${month}-${day}`;
  };

  const findVolumeAnchorIndex = (inputBars, rawLookback = 120) => {
    const bars = Array.isArray(inputBars) ? inputBars : [];
    if (!bars.length) return -1;
    const lookback = Math.max(1, Math.floor(finite(rawLookback, 120)));
    const start = Math.max(0, bars.length - lookback);
    let anchorIndex = start;
    let maxVolume = -Infinity;
    for (let i = start; i < bars.length; i += 1) {
      const volume = Math.max(0, finite(bars[i] && bars[i].volume, 0));
      if (volume >= maxVolume) {
        maxVolume = volume;
        anchorIndex = i;
      }
    }
    return anchorIndex;
  };

  const compute = (inputBars, rawSettings, context) => {
    const bars = Array.isArray(inputBars) ? inputBars : [];
    const settings = normalizeSettings(rawSettings);
    const ctx = context && typeof context === "object" ? context : {};
    const getDayKey = typeof ctx.getDayKey === "function" ? ctx.getDayKey : null;
    const offsetMinutes = finite(ctx.timezoneOffsetMinutes, 0);
    const n = bars.length;
    const requestedAnchorIndex = Math.floor(finite(ctx.anchorIndex, -1));
    const anchorIndex = requestedAnchorIndex >= 0 && requestedAnchorIndex < n
      ? requestedAnchorIndex
      : -1;
    const volumeAnchored = anchorIndex >= 0;
    const vwap = new Array(n).fill(NaN);
    const dev = new Array(n).fill(NaN);
    const prevVwap = new Array(n).fill(NaN);
    const dayKeys = new Array(n).fill("");
    const upper = Array.from({ length: 5 }, () => new Array(n).fill(NaN));
    const lower = Array.from({ length: 5 }, () => new Array(n).fill(NaN));
    const upMultipliers = [settings.devUp1, settings.devUp2, settings.devUp3, settings.devUp4, settings.devUp5];
    const downMultipliers = [settings.devDn1, settings.devDn2, settings.devDn3, settings.devDn4, settings.devDn5];
    let vwapSum = 0;
    let volumeSum = 0;
    let v2Sum = 0;
    let previousSessionClose = NaN;
    let currentPrevVwap = NaN;

    for (let i = 0; i < n; i += 1) {
      const bar = bars[i] || {};
      const high = finite(bar.high);
      const low = finite(bar.low);
      const volume = Math.max(0, finite(bar.volume, 0));
      const time = finite(bar.time, 0);
      let dayKey = getDayKey ? String(getDayKey(bar, i) || "") : "";
      if (!dayKey) dayKey = defaultDayKey(time, offsetMinutes);
      dayKeys[i] = dayKey;
      if (volumeAnchored && i < anchorIndex) continue;
      const newSession = volumeAnchored
        ? i === anchorIndex
        : i === 0 || dayKeys[i] !== dayKeys[i - 1];
      if (newSession) {
        if (!volumeAnchored && i > 0 && Number.isFinite(vwap[i - 1])) previousSessionClose = vwap[i - 1];
        currentPrevVwap = previousSessionClose;
        vwapSum = 0;
        volumeSum = 0;
        v2Sum = 0;
      }
      prevVwap[i] = currentPrevVwap;
      if (!Number.isFinite(high) || !Number.isFinite(low)) continue;
      const hl2 = (high + low) / 2;
      vwapSum += hl2 * volume;
      volumeSum += volume;
      v2Sum += volume * hl2 * hl2;
      if (volumeSum <= 0) continue;
      vwap[i] = vwapSum / volumeSum;
      const variance = Math.max(v2Sum / volumeSum - vwap[i] * vwap[i], 0);
      dev[i] = Math.sqrt(variance);
      for (let group = 0; group < 5; group += 1) {
        upper[group][i] = vwap[i] + upMultipliers[group] * dev[i];
        lower[group][i] = vwap[i] - downMultipliers[group] * dev[i];
      }
    }

    const enabled = [true, settings.showDv2, settings.showDv3, settings.showDv4, settings.showDv5];
    const scaleUpper = new Array(n).fill(NaN);
    const scaleLower = new Array(n).fill(NaN);
    for (let i = 0; i < n; i += 1) {
      const upperValues = [];
      const lowerValues = [];
      for (let group = 0; group < 5; group += 1) {
        if (!enabled[group]) continue;
        if (Number.isFinite(upper[group][i])) upperValues.push(upper[group][i]);
        if (Number.isFinite(lower[group][i])) lowerValues.push(lower[group][i]);
      }
      if (settings.showPrevVWAP && Number.isFinite(prevVwap[i])) {
        upperValues.push(prevVwap[i]);
        lowerValues.push(prevVwap[i]);
      }
      if (upperValues.length) scaleUpper[i] = Math.max(...upperValues);
      if (lowerValues.length) scaleLower[i] = Math.min(...lowerValues);
    }

    return {
      settings,
      anchorIndex,
      volumeAnchored,
      dayKeys,
      vwap,
      dev,
      upper,
      lower,
      prevVwap,
      enabled,
      scaleUpper,
      scaleLower,
    };
  };

  return Object.freeze({ DEFAULTS, normalizeSettings, usesVolumeAnchor, findVolumeAnchorIndex, compute });
});
