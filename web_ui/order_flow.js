(function (root, factory) {
  const api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.OrderFlowIndicator = api;
})(typeof globalThis !== "undefined" ? globalThis : this, function () {
  "use strict";

  const COLORS = Object.freeze({
    // TradingView 风格：绿涨红跌（同时保留“强弱渐变”）
    up: "#26A69A",
    upHi: "#7BD7CE",
    upLo: "#0F3F3A",
    down: "#EF5350",
    downHi: "#FF9A98",
    downLo: "#4A1615",
    gold: "#F4B740",
    panel: "rgba(10,21,32,0.88)",
    head: "#132133",
    grid: "#2A3A4A",
    text: "#EAF2F8",
    muted: "#8A97A6",
  });

  const DEFAULTS = Object.freeze({
    cvdReset: "Session",
    absMult: 1.8,
    absBody: 0.35,
    divLen: 8,
    candOn: false,
    levelsN: 5,
    lineW: 2,
    lineGlow: false,
    markOn: false,
    showHUD: false,
    hudPos: "Top Right",
  });

  const finite = (value, fallback = NaN) => {
    const number = Number(value);
    return Number.isFinite(number) ? number : fallback;
  };

  const clamp = (value, low, high) => Math.min(high, Math.max(low, value));

  const normalizeSettings = (raw) => {
    const value = raw && typeof raw === "object" ? raw : {};
    const reset = ["Session", "Week", "None"].includes(value.cvdReset) ? value.cvdReset : DEFAULTS.cvdReset;
    const hudPos = ["Top Right", "Top Left", "Bottom Right", "Bottom Left", "Middle Right"].includes(value.hudPos)
      ? value.hudPos
      : DEFAULTS.hudPos;
    return {
      cvdReset: reset,
      absMult: clamp(finite(value.absMult, DEFAULTS.absMult), 1.2, 5),
      absBody: clamp(finite(value.absBody, DEFAULTS.absBody), 0.1, 1),
      divLen: Math.round(clamp(finite(value.divLen, DEFAULTS.divLen), 3, 30)),
      candOn: value.candOn === undefined ? DEFAULTS.candOn : !!value.candOn,
      levelsN: Math.round(clamp(finite(value.levelsN, DEFAULTS.levelsN), 0, 20)),
      lineW: Math.round(clamp(finite(value.lineW, DEFAULTS.lineW), 1, 5)),
      lineGlow: value.lineGlow === undefined ? DEFAULTS.lineGlow : !!value.lineGlow,
      markOn: value.markOn === undefined ? DEFAULTS.markOn : !!value.markOn,
      showHUD: value.showHUD === undefined ? DEFAULTS.showHUD : !!value.showHUD,
      hudPos,
    };
  };

  const sma = (values, period) => {
    const out = new Array(values.length).fill(NaN);
    const p = Math.max(1, Math.round(period));
    let sum = 0;
    let valid = 0;
    for (let i = 0; i < values.length; i += 1) {
      const current = finite(values[i]);
      if (Number.isFinite(current)) {
        sum += current;
        valid += 1;
      }
      if (i >= p) {
        const dropped = finite(values[i - p]);
        if (Number.isFinite(dropped)) {
          sum -= dropped;
          valid -= 1;
        }
      }
      if (i >= p - 1 && valid === p) out[i] = sum / p;
    }
    return out;
  };

  // Pine ta.rma(): seed with an SMA, then use alpha = 1 / length.
  const rma = (values, period) => {
    const out = new Array(values.length).fill(NaN);
    const p = Math.max(1, Math.round(period));
    const seed = sma(values, p);
    let previous = NaN;
    for (let i = 0; i < values.length; i += 1) {
      const current = finite(values[i]);
      if (!Number.isFinite(previous)) {
        if (Number.isFinite(seed[i])) {
          previous = seed[i];
          out[i] = previous;
        }
      } else if (Number.isFinite(current)) {
        previous = (current + previous * (p - 1)) / p;
        out[i] = previous;
      }
    }
    return out;
  };

  const trueRange = (bars) => bars.map((bar, index) => {
    const high = finite(bar && bar.high);
    const low = finite(bar && bar.low);
    const previousClose = index > 0 ? finite(bars[index - 1] && bars[index - 1].close) : NaN;
    if (!Number.isFinite(high) || !Number.isFinite(low)) return NaN;
    if (!Number.isFinite(previousClose)) return high - low;
    return Math.max(high - low, Math.abs(high - previousClose), Math.abs(low - previousClose));
  });

  const parseHex = (hex) => {
    const raw = String(hex || "").replace(/^#/, "");
    if (!/^[0-9a-f]{6}$/i.test(raw)) return [0, 0, 0];
    return [parseInt(raw.slice(0, 2), 16), parseInt(raw.slice(2, 4), 16), parseInt(raw.slice(4, 6), 16)];
  };

  const hex = (value) => Math.round(clamp(value, 0, 255)).toString(16).padStart(2, "0").toUpperCase();

  const gradient = (from, to, strength) => {
    const a = parseHex(from);
    const b = parseHex(to);
    const t = clamp(finite(strength, 0), 0, 1);
    return `#${hex(a[0] + (b[0] - a[0]) * t)}${hex(a[1] + (b[1] - a[1]) * t)}${hex(a[2] + (b[2] - a[2]) * t)}`;
  };

  const utcDayKey = (seconds, offsetMinutes) => {
    const date = new Date(finite(seconds, 0) * 1000 + finite(offsetMinutes, 0) * 60000);
    const year = date.getUTCFullYear();
    const month = String(date.getUTCMonth() + 1).padStart(2, "0");
    const day = String(date.getUTCDate()).padStart(2, "0");
    return `${year}-${month}-${day}`;
  };

  const isoWeekKey = (dayKey) => {
    const match = String(dayKey || "").match(/^(\d{4})-(\d{2})-(\d{2})$/);
    if (!match) return String(dayKey || "");
    const date = new Date(Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3])));
    const weekday = date.getUTCDay() || 7;
    date.setUTCDate(date.getUTCDate() + 4 - weekday);
    const yearStart = new Date(Date.UTC(date.getUTCFullYear(), 0, 1));
    const week = Math.ceil((((date - yearStart) / 86400000) + 1) / 7);
    return `${date.getUTCFullYear()}-W${String(week).padStart(2, "0")}`;
  };

  const isPivotHigh = (values, center, length) => {
    const value = finite(values[center]);
    if (!Number.isFinite(value) || center < length || center + length >= values.length) return false;
    for (let i = center - length; i <= center + length; i += 1) {
      if (i !== center && finite(values[i]) > value) return false;
    }
    return true;
  };

  const isPivotLow = (values, center, length) => {
    const value = finite(values[center]);
    if (!Number.isFinite(value) || center < length || center + length >= values.length) return false;
    for (let i = center - length; i <= center + length; i += 1) {
      if (i !== center && finite(values[i]) < value) return false;
    }
    return true;
  };

  const compute = (inputBars, rawSettings, context) => {
    const bars = Array.isArray(inputBars) ? inputBars : [];
    const settings = normalizeSettings(rawSettings);
    const ctx = context && typeof context === "object" ? context : {};
    const n = bars.length;
    const mintick = Math.max(finite(ctx.mintick, 0.000000001), 0.000000001);
    const isIntraday = ctx.isIntraday !== false;
    const confirmedCount = Math.round(clamp(finite(ctx.confirmedCount, n), 0, n));
    const getSessionKey = typeof ctx.getSessionKey === "function" ? ctx.getSessionKey : null;

    const open = bars.map((bar) => finite(bar && bar.open));
    const high = bars.map((bar) => finite(bar && bar.high));
    const low = bars.map((bar) => finite(bar && bar.low));
    const close = bars.map((bar) => finite(bar && bar.close));
    const volume = bars.map((bar) => Math.max(0, finite(bar && bar.volume, 0)));
    const delta = new Array(n).fill(0);
    const buyVol = new Array(n).fill(0);
    const sellVol = new Array(n).fill(0);
    const buyShare = new Array(n).fill(50);
    const dayKeys = new Array(n).fill("");
    const weekKeys = new Array(n).fill("");

    for (let i = 0; i < n; i += 1) {
      const range = Math.max(high[i] - low[i], mintick);
      const vol = volume[i];
      buyVol[i] = vol * (close[i] - low[i]) / range;
      sellVol[i] = vol * (high[i] - close[i]) / range;
      delta[i] = buyVol[i] - sellVol[i];
      buyShare[i] = vol > 0 ? buyVol[i] / vol * 100 : 50;
      const time = finite(bars[i] && bars[i].time, 0);
      let day = getSessionKey ? String(getSessionKey(bars[i], i) || "") : "";
      if (!day) day = utcDayKey(time, finite(ctx.timezoneOffsetMinutes, 0));
      dayKeys[i] = day;
      weekKeys[i] = isoWeekKey(day);
    }

    const cvd = new Array(n).fill(0);
    for (let i = 0; i < n; i += 1) {
      const sessionReset = isIntraday && i > 0 && dayKeys[i] !== dayKeys[i - 1];
      const weekReset = i > 0 && weekKeys[i] !== weekKeys[i - 1];
      const resetNow = settings.cvdReset === "Session"
        ? sessionReset
        : (settings.cvdReset === "Week" ? weekReset : false);
      cvd[i] = (i === 0 || resetNow) ? delta[i] : cvd[i - 1] + delta[i];
    }

    const atr14 = rma(trueRange(bars), 14);
    const volAvg = sma(volume, 20);
    const deltaAbsAvg = sma(delta.map((value) => Math.abs(value)), 20);
    const absorption = new Array(n).fill(false);
    const absBuy = new Array(n).fill(false);
    const bearDiv = new Array(n).fill(false);
    const bullDiv = new Array(n).fill(false);

    for (let i = 0; i < n; i += 1) {
      absorption[i] = Number.isFinite(volAvg[i]) && Number.isFinite(atr14[i])
        && volume[i] > volAvg[i] * settings.absMult
        && Math.abs(close[i] - open[i]) < atr14[i] * settings.absBody;
      absBuy[i] = absorption[i] && delta[i] >= 0;
    }

    const events = [];
    const alerts = [];
    const pushEvent = (event) => {
      events.push(event);
      if (events.length > 60) events.shift();
    };
    let lastPH = NaN;
    let lastPHd = NaN;
    let lastPL = NaN;
    let lastPLd = NaN;
    const length = settings.divLen;

    for (let i = 0; i < confirmedCount; i += 1) {
      if (absorption[i]) {
        pushEvent({
          kind: "absorption",
          barIndex: i,
          confirmedAt: i,
          time: finite(bars[i] && bars[i].time),
          price: (high[i] + low[i]) / 2,
          color: COLORS.gold,
          direction: absBuy[i] ? "buy" : "sell",
        });
        alerts.push({ kind: "absorption", confirmedAt: i, time: finite(bars[i] && bars[i].time) });
      }

      if (i >= length * 2) {
        const center = i - length;
        if (isPivotHigh(high, center, length)) {
          const pivot = high[center];
          const cvdAt = cvd[center];
          if (Number.isFinite(lastPH) && pivot > lastPH && cvdAt < lastPHd) {
            bearDiv[i] = true;
            pushEvent({
              kind: "bearDiv",
              barIndex: center,
              confirmedAt: i,
              time: finite(bars[center] && bars[center].time),
              price: high[center],
              color: COLORS.down,
              direction: "sell",
            });
            alerts.push({ kind: "bearDiv", confirmedAt: i, time: finite(bars[i] && bars[i].time) });
          }
          lastPH = pivot;
          lastPHd = cvdAt;
        }
        if (isPivotLow(low, center, length)) {
          const pivot = low[center];
          const cvdAt = cvd[center];
          if (Number.isFinite(lastPL) && pivot < lastPL && cvdAt > lastPLd) {
            bullDiv[i] = true;
            pushEvent({
              kind: "bullDiv",
              barIndex: center,
              confirmedAt: i,
              time: finite(bars[center] && bars[center].time),
              price: low[center],
              color: COLORS.up,
              direction: "buy",
            });
            alerts.push({ kind: "bullDiv", confirmedAt: i, time: finite(bars[i] && bars[i].time) });
          }
          lastPL = pivot;
          lastPLd = cvdAt;
        }
      }

      if (i > 0 && cvd[i - 1] <= 0 && cvd[i] > 0) {
        alerts.push({ kind: "cvdPositive", confirmedAt: i, time: finite(bars[i] && bars[i].time) });
      }
      if (i > 0 && cvd[i - 1] >= 0 && cvd[i] < 0) {
        alerts.push({ kind: "cvdNegative", confirmedAt: i, time: finite(bars[i] && bars[i].time) });
      }
    }

    const candleStyles = bars.map((bar, i) => {
      const base = finite(deltaAbsAvg[i]);
      const strength = Math.min(1, Math.abs(delta[i]) / ((Number.isFinite(base) ? base : NaN) * 1.2 + 1e-9));
      const safeStrength = Number.isFinite(strength) ? strength : 0;
      // 提升“强弱”对颜色的作用，避免变色不明显
      // - 先放大，再用幂函数把中低强度拉开
      // - 再给一个最低可见度，确保弱信号也能看出来
      const boosted = Math.min(1, safeStrength * 1.8);
      const curved = Math.pow(boosted, 0.65);
      const visible = Math.min(1, 0.15 + curved * 0.85);
      const positive = delta[i] >= 0;
      return {
        ...bar,
        color: gradient(positive ? COLORS.upLo : COLORS.downLo, positive ? COLORS.up : COLORS.down, visible),
        borderColor: gradient(positive ? COLORS.up : COLORS.down, positive ? COLORS.upHi : COLORS.downHi, visible),
        wickColor: gradient(positive ? COLORS.up : COLORS.down, positive ? COLORS.upHi : COLORS.downHi, visible),
      };
    });

    const markers = settings.markOn ? events.slice(-22).map((event) => {
      if (event.kind === "absorption") {
        const buy = event.direction === "buy";
        return {
          time: event.time,
          position: buy ? "belowBar" : "aboveBar",
          color: COLORS.gold,
          shape: buy ? "arrowUp" : "arrowDown",
          text: "ABSORB",
        };
      }
      const bullish = event.kind === "bullDiv";
      return {
        time: event.time,
        position: bullish ? "belowBar" : "aboveBar",
        color: bullish ? COLORS.up : COLORS.down,
        shape: bullish ? "arrowUp" : "arrowDown",
        text: "DIVERGENCE",
      };
    }) : [];

    const last = n - 1;
    const lastSignal = last < 0
      ? "none"
      : (bearDiv[last] ? "bearDiv" : (bullDiv[last] ? "bullDiv" : (absorption[last] ? "absorption" : (last > 0 && cvd[last] >= cvd[last - 1] ? "cvdRising" : "cvdFalling"))));
    const latest = last < 0 ? null : {
      cvd: cvd[last],
      delta: delta[last],
      buyShare: buyShare[last],
      buyersInControl: cvd[last] >= 0,
      absorption: absorption[last],
      absBuy: absBuy[last],
      bearDiv: bearDiv[last],
      bullDiv: bullDiv[last],
      signal: lastSignal,
    };

    return {
      settings,
      colors: COLORS,
      delta,
      buyVol,
      sellVol,
      buyShare,
      cvd,
      atr14,
      volAvg,
      deltaAbsAvg,
      absorption,
      absBuy,
      bearDiv,
      bullDiv,
      candleStyles,
      events,
      levels: settings.levelsN > 0 ? events.slice(-settings.levelsN) : [],
      markers,
      alerts,
      latest,
      confirmedCount,
    };
  };

  return Object.freeze({ COLORS, DEFAULTS, normalizeSettings, sma, rma, trueRange, compute });
});
