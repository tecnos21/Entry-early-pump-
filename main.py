"""
Low-Price EARLY PUMP Scanner  v2  (Bybit USDT perpetuals)
==========================================================
Goal: be IN FRONT of the move on low-priced coins, not chasing it.

Three detectors run together:

  1) ⚡ PUMP STARTING (LIVE)   Watches every coin's price every ~10 seconds. If a coin rises
                               ~1-2% inside the last 1-3 minutes AND 1-minute volume surges,
                               it alerts while the big candle is still forming.
  2) ✅ EARLY PUMP (confirmed) Slower backup on 5-minute candles: a bigger move with a volume
                               surge. Catches anything the live trigger missed.
  3) 👀 SETUP BUILDING         Pre-pump watchlist. Finds the pattern that often comes before a
                               pump: tight base, small green candles, higher lows, shrinking
                               candle size, volume creeping up. Hit-or-miss by nature.

Only coins priced between PRICE_MIN and PRICE_MAX are scanned (default: up to $0.06).
No Bybit API key is needed (public market data only).

Environment variables (Railway -> Variables). Only the first one is required:
  EARLY_WEBHOOK_URL    Discord webhook for pump alerts (falls back to DISCORD_WEBHOOK_URL)
  WATCH_WEBHOOK_URL    optional separate channel for 👀 SETUP alerts (falls back to the one above)
  SENSITIVITY          early | balanced | strict          (default: early)
  PRICE_MAX / PRICE_MIN   price range to scan             (default: 0.06 / 0)
  ENABLE_SETUP         set to "false" to turn the 👀 watchlist off
  SEND_STARTUP_TEST    set to "true" to post a test message on start
  BYBIT_BASE_URL       only to switch API domain          (default api.bytick.com)

NFA - a scanner, not advice. Small-coin pumps reverse fast. Size small.
"""

import os
import time
import requests
from collections import deque
from datetime import datetime, timezone

# ──────────────────────────────────────────────────────────────
#  SETTINGS
# ──────────────────────────────────────────────────────────────
BASE_URL    = os.environ.get("BYBIT_BASE_URL", "https://api.bytick.com").rstrip("/")
WEBHOOK_URL = os.environ.get("EARLY_WEBHOOK_URL") or os.environ.get("DISCORD_WEBHOOK_URL")
WATCH_URL   = os.environ.get("WATCH_WEBHOOK_URL") or WEBHOOK_URL

def env_float(name, default):
    """Read a number from an environment variable. Blank or not-a-number -> warn and use default."""
    raw = os.environ.get(name, "")
    if not raw.strip():
        return default
    try:
        return float(raw)
    except ValueError:
        print(f"⚠️  {name} is set to '{raw}', which is not a number. Using default {default}")
        return default

PRICE_MAX = env_float("PRICE_MAX", 0.06)   # only coins at or below this price
PRICE_MIN = env_float("PRICE_MIN", 0.0)    # optional floor

# How early / how strict.
#   fast_pct  LIVE trigger: % rise within the last 1-3 minutes
#   fast_vol  LIVE trigger: last-3-minute volume must be this many times normal
#   m15/m30/m1h  5-minute-candle backup: % rise over 15m / 30m / 1h (any one is enough)
#   vol       5-minute backup: last-15-minute volume vs normal
PRESETS = {
    "early":    {"fast_pct": 1.2, "fast_vol": 3.0, "m15": 4.0, "m30": 6.0,  "m1h": 8.0,  "vol": 2.5},
    "balanced": {"fast_pct": 1.8, "fast_vol": 3.5, "m15": 6.0, "m30": 9.0,  "m1h": 12.0, "vol": 3.0},
    "strict":   {"fast_pct": 2.5, "fast_vol": 4.5, "m15": 8.0, "m30": 12.0, "m1h": 16.0, "vol": 4.0},
}
SENSITIVITY = os.environ.get("SENSITIVITY", "early").strip().lower()
if SENSITIVITY not in PRESETS:
    print(f"⚠️  Unknown SENSITIVITY '{SENSITIVITY}', using 'early'")
    SENSITIVITY = "early"
P = PRESETS[SENSITIVITY]

# Safety filters
MIN_TURNOVER_24H    = 250_000    # coin must trade at least this many USDT per day
MAX_SPREAD_PCT      = 1.5        # skip coins whose bid/ask gap is wider than this %
MAX_EXT_2H          = 35.0       # skip if already up more than this % over the last 2 hours
MIN_BARS            = 36         # need ~3h of 5-minute candles to judge "normal"

# LIVE trigger
FAST_WINDOWS        = (60, 120, 180)   # look-back windows in seconds
FAST_NEAR_HIGH_PCT  = 0.5        # price must still be within this % of the window's high
FAST_MIN_FLOW       = 4_000      # USDT traded in the last 3 minutes (1-minute candles)

# 5-minute backup
MIN_RECENT_FLOW_15M = 15_000
NOT_FADING_PCT      = 3.0
PREFILTER_1H_PCT    = 1.5

# 👀 SETUP watchlist
ENABLE_SETUP        = os.environ.get("ENABLE_SETUP", "true").strip().lower() != "false"
SETUP_MAX_RANGE     = 8.0        # the last 2h must fit inside this % range (tight base)
SETUP_MIN_SCORE     = 3          # need at least 3 of the 4 pattern checks
SETUP_MIN_FLOW_30M  = 5_000      # and some real money flowing (USDT in the last 30 min)
SETUP_BATCH         = 10         # coins checked per scan (round-robin through the list)
SETUP_COOLDOWN_SEC  = 3 * 3600
MAX_SETUP_PER_HOUR  = 6

# Behaviour
SCAN_INTERVAL       = 10         # seconds between scans
COOLDOWN_SEC        = 1800       # same coin can't pump-alert again for 30 minutes
MAX_CANDIDATES      = 60
MAX_ALERTS_PER_SCAN = 5
MAX_ALERTS_PER_HOUR = 25         # flood protection for pump alerts
KLINE_DELAY         = 0.12       # pause between candle requests (rate limits)
EXCLUDE             = set()      # symbols to never alert on, e.g. {"FOOUSDT"}

HEADERS = {"User-Agent": "Mozilla/5.0"}

# ──────────────────────────────────────────────────────────────
#  SMALL HELPERS
# ──────────────────────────────────────────────────────────────
def fnum(v, default=0.0):
    try:
        return float(v)
    except (TypeError, ValueError):
        return default

def now_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

def fmt_price(p):
    return f"${p:.6f}" if p >= 0.001 else f"${p:.8f}"

def fmt_usd(v):
    v = fnum(v)
    if v >= 1_000_000_000: return f"${v/1_000_000_000:.2f}B"
    if v >= 1_000_000:     return f"${v/1_000_000:.2f}M"
    if v >= 1_000:         return f"${v/1_000:.1f}K"
    return f"${v:.0f}"

# ──────────────────────────────────────────────────────────────
#  DISCORD
# ──────────────────────────────────────────────────────────────
def send_discord(msg, username="⚡ Early Pump Scanner", url=None):
    target = url or WEBHOOK_URL
    if not target:
        print("  [!] No webhook set")
        return False
    try:
        r = requests.post(target, json={"content": msg, "username": username}, timeout=10)
        if r.status_code in (200, 204):
            print("  [✓] Alert sent to Discord")
            return True
        print(f"  [!] Discord error {r.status_code}: {r.text[:120]}")
    except Exception as e:
        print(f"  [!] Discord send failed: {e}")
    return False

# ──────────────────────────────────────────────────────────────
#  BYBIT API (public, no key)
# ──────────────────────────────────────────────────────────────
def api_get(path, params=None):
    try:
        r = requests.get(BASE_URL + path, params=params, timeout=15, headers=HEADERS)
        try:
            data = r.json()
        except ValueError:
            if r.status_code == 403:
                print("  [api] HTTP 403: Bybit is blocking this server's region. "
                      "In Railway: service Settings -> Region -> pick ONE non-US region, then redeploy.")
            else:
                print(f"  [api] {path}: HTTP {r.status_code}, not JSON: {r.text[:120]!r}")
            return None
        if data.get("retCode") == 0:
            return data.get("result", {})
        print(f"  [api] {path}: retCode={data.get('retCode')} msg={data.get('retMsg')}")
    except Exception as e:
        print(f"  [api error] {path}: {e}")
    return None

def fetch_tickers():
    res = api_get("/v5/market/tickers", {"category": "linear"})
    return res.get("list", []) if res else []

def fetch_instruments():
    """All tradable USDT perpetuals -> {symbol: launch_time_ms}"""
    out, cursor = {}, None
    for _ in range(10):
        params = {"category": "linear", "limit": 1000}
        if cursor:
            params["cursor"] = cursor
        res = api_get("/v5/market/instruments-info", params)
        if not res:
            break
        for it in res.get("list", []):
            if (it.get("status") == "Trading"
                    and it.get("contractType") == "LinearPerpetual"
                    and it.get("quoteCoin") == "USDT"):
                out[it["symbol"]] = fnum(it.get("launchTime"), 0)
        cursor = res.get("nextPageCursor")
        if not cursor:
            break
    return out

def fetch_bars(symbol, interval="5", limit=60):
    """Candles, OLDEST FIRST. Each bar: [start, open, high, low, close, volume, turnover_usdt].
    The last bar is still forming."""
    res = api_get("/v5/market/kline", {"category": "linear", "symbol": symbol,
                                       "interval": interval, "limit": limit})
    rows = res.get("list", []) if res else []
    bars = []
    for k in reversed(rows):            # Bybit returns newest first
        try:
            bars.append([fnum(k[0]), fnum(k[1]), fnum(k[2]), fnum(k[3]),
                         fnum(k[4]), fnum(k[5]), fnum(k[6])])
        except (IndexError, TypeError):
            continue
    return bars

def fetch_oi_changes(symbol):
    """Real OI change over ~5m and ~1h from Bybit's OI history. Returns (d5m, d1h) or (None, None)."""
    res = api_get("/v5/market/open-interest", {"category": "linear", "symbol": symbol,
                                               "intervalTime": "5min", "limit": 14})
    rows = res.get("list", []) if res else []
    vals = [fnum(r.get("openInterest")) for r in rows]      # newest first
    d5 = d1h = None
    if len(vals) >= 2 and vals[1] > 0:
        d5 = (vals[0] - vals[1]) / vals[1] * 100
    if len(vals) >= 13 and vals[12] > 0:
        d1h = (vals[0] - vals[12]) / vals[12] * 100
    return d5, d1h

# ──────────────────────────────────────────────────────────────
#  MEASUREMENTS (shared by all detectors)
# ──────────────────────────────────────────────────────────────
def measure_5m(price, bars):
    """Price rise over 15m / 30m / 1h / 2h from 5-minute candles (ref = open of the bar that far back)."""
    def rise(n):
        ref = bars[-n][1]
        return (price - ref) / ref * 100 if ref > 0 else 0.0
    return {
        "m15": rise(3), "m30": rise(6), "m1h": rise(12), "m2h": rise(24),
        "recent_high": max(b[2] for b in bars[-3:]),
        "base_low": min(b[3] for b in bars[-27:-3]),
    }

def volume_spike(bars, recent_n, base_n):
    """USDT flow of the last `recent_n` candles vs the normal flow for that many candles."""
    recent = sum(b[6] for b in bars[-recent_n:])
    base_bars = bars[-(recent_n + base_n):-recent_n]
    if len(base_bars) < 10:
        return 0.0, recent
    normal = (sum(b[6] for b in base_bars) / len(base_bars)) * recent_n
    return (recent / normal if normal > 0 else 0.0), recent

# ──────────────────────────────────────────────────────────────
#  DETECTOR 1: LIVE (as it happens)
# ──────────────────────────────────────────────────────────────
price_hist = {}      # symbol -> deque of (timestamp, price) taken from the tickers call

def record_tick(symbol, price, now):
    price_hist.setdefault(symbol, deque(maxlen=60)).append((now, price))

def fast_trigger(symbol, price, now):
    """Has this coin jumped within the last 1-3 minutes and is it still at the highs?
    Returns (window_seconds, rise_pct, low_price) or None."""
    hist = price_hist.get(symbol)
    if not hist or len(hist) < 3:
        return None
    best = None
    for w in FAST_WINDOWS:
        pts = [p for ts, p in hist if now - ts <= w]
        if len(pts) < 2:
            continue
        lo, hi = min(pts), max(pts)
        if lo <= 0:
            continue
        rise = (price - lo) / lo * 100
        if rise >= P["fast_pct"] and price >= hi * (1 - FAST_NEAR_HIGH_PCT / 100):
            if best is None or rise > best[1]:
                best = (w, rise, lo)
    return best

def evaluate_live(price, bars1, bars5, trig):
    """Confirm a live price jump with real money (1-minute volume) and make sure it's not a top."""
    if len(bars5) < MIN_BARS or len(bars1) < 20 or price <= 0:
        return None
    m = measure_5m(price, bars5)
    if m["m2h"] > MAX_EXT_2H:
        return None
    spike, flow = volume_spike(bars1, 3, 30)
    if spike < P["fast_vol"] or flow < FAST_MIN_FLOW:
        return None
    m.update(spike=spike, flow=flow, flow_label="last 3 min",
             live_window=trig[0], live_rise=trig[1], live_low=trig[2])
    return m

# ──────────────────────────────────────────────────────────────
#  DETECTOR 2: 5-MINUTE CONFIRMED (backup)
# ──────────────────────────────────────────────────────────────
def evaluate_confirmed(price, bars5):
    if len(bars5) < MIN_BARS or price <= 0:
        return None
    m = measure_5m(price, bars5)
    if not (m["m15"] >= P["m15"] or m["m30"] >= P["m30"] or m["m1h"] >= P["m1h"]):
        return None
    spike, flow = volume_spike(bars5, 3, 30)
    if spike < P["vol"] or flow < MIN_RECENT_FLOW_15M:
        return None
    if m["m2h"] > MAX_EXT_2H:
        return None
    if price < m["recent_high"] * (1 - NOT_FADING_PCT / 100):
        return None
    m.update(spike=spike, flow=flow, flow_label="last 15 min")
    return m

# ──────────────────────────────────────────────────────────────
#  DETECTOR 3: 👀 SETUP BUILDING (pre-pump pattern)
# ──────────────────────────────────────────────────────────────
def detect_setup(bars5):
    """Looks for: tight base + shrinking candles + mostly-green small candles + higher lows
    + volume creeping up. Needs SETUP_MIN_SCORE of the 4 checks. Uses completed candles only."""
    if len(bars5) < 40:
        return None
    done = bars5[:-1]
    base = done[-24:]
    hi = max(b[2] for b in base)
    lo = min(b[3] for b in base)
    if lo <= 0:
        return None
    range_pct = (hi - lo) / lo * 100
    if range_pct > SETUP_MAX_RANGE:
        return None

    last12, prior = done[-12:], done[-36:-12]
    last6, prev6 = done[-6:], done[-12:-6]

    def avg_range(bs):
        vals = [(b[2] - b[3]) / b[4] * 100 for b in bs if b[4] > 0]
        return sum(vals) / len(vals) if vals else 0.0

    prior_rng = avg_range(prior)
    compression = avg_range(last12) / prior_rng if prior_rng > 0 else 1.0
    greens = sum(1 for b in last12 if b[4] > b[1])
    higher_lows = min(b[3] for b in last6) > min(b[3] for b in prev6)
    flow6 = sum(b[6] for b in last6)
    earlier = done[-30:-6]
    pace = (sum(b[6] for b in earlier) / len(earlier)) * 6 if earlier else 0
    vol_up = flow6 / pace if pace > 0 else 0.0
    flow30 = flow6

    checks = {
        "compression": compression <= 0.75,
        "greens":      greens >= 7,
        "higher_lows": higher_lows,
        "volume":      vol_up >= 1.25,
    }
    score = sum(checks.values())
    if score < SETUP_MIN_SCORE or flow30 < SETUP_MIN_FLOW_30M:
        return None
    return {"score": score, "checks": checks, "range_pct": range_pct, "greens": greens,
            "compression": compression, "vol_up": vol_up, "breakout": hi}

# ──────────────────────────────────────────────────────────────
#  MESSAGES
# ──────────────────────────────────────────────────────────────
def build_pump_message(symbol, price, t, m, d5, d1h, listed_days, live):
    base_dist = (price - m["base_low"]) / price * 100 if price > 0 else 0
    funding   = fnum(t.get("fundingRate")) * 100
    chg24     = fnum(t.get("price24hPcnt")) * 100
    oi_val    = fnum(t.get("openInterestValue"))
    oi_5m     = f"{d5:+.2f}%" if d5 is not None else "n/a"
    oi_1h     = f"{d1h:+.1f}%" if d1h is not None else "n/a"
    oi_note   = " ✅ building" if (d1h is not None and d1h >= 3) else ""
    new_line  = f"\n🆕 Listed {int(listed_days)} days ago" if listed_days is not None and listed_days <= 30 else ""
    fund_note = " (shorts paying)" if funding < -0.005 else ""

    if live:
        head = f"⚡ **PUMP STARTING — {symbol}**  🔴 LIVE"
        now_line = (f"🚀 Right now    {m['live_rise']:+.1f}% in the last {m['live_window']}s "
                    f"(from {fmt_price(m['live_low'])})\n")
        foot = "Live alert: the move is happening now. It can reverse fast. Check the chart first."
    else:
        head = f"✅ **EARLY PUMP — {symbol}**  (5m confirmed)"
        now_line = ""
        foot = "Early alert, not a buy signal. Check the chart before acting."

    return f"""{head}
━━━━━━━━━━━━━━━━━━━━━━━━
💰 Price        {fmt_price(price)}  (low-price zone ≤ ${PRICE_MAX})
{now_line}📈 Move         {m['m15']:+.1f}% / 15m   {m['m30']:+.1f}% / 30m   {m['m1h']:+.1f}% / 1h
⚡ Volume       {m['spike']:.1f}x normal  ({m['flow_label']} flow {fmt_usd(m['flow'])})
📏 Extension    {m['m2h']:+.1f}% over 2h  (alerts stop above +{MAX_EXT_2H:.0f}%)
🛡 Base low     {fmt_price(m['base_low'])}  ({base_dist:.1f}% below price)
💸 Funding      {funding:+.4f}% per settlement{fund_note}
📦 OI           {oi_5m} (5m)   {oi_1h} (1h){oi_note}   total {fmt_usd(oi_val)}
📊 24h          {chg24:+.1f}%   turnover {fmt_usd(t.get('turnover24h'))}{new_line}
━━━━━━━━━━━━━━━━━━━━━━━━
⏰ {now_utc()} UTC  ·  mode: {SENSITIVITY}
{foot}
NFA · DYOR · Size accordingly"""

def build_setup_message(symbol, price, t, s):
    dist = (s["breakout"] - price) / price * 100 if price > 0 else 0
    level_txt = f"{dist:.1f}% above price" if dist > 0 else "price is already at or above it"
    funding = fnum(t.get("fundingRate")) * 100
    chg24   = fnum(t.get("price24hPcnt")) * 100
    c = s["checks"]
    tick = lambda ok: "✅" if ok else "▫️"
    return f"""👀 **SETUP BUILDING — {symbol}**
━━━━━━━━━━━━━━━━━━━━━━━━
💰 Price          {fmt_price(price)}
🧱 Tight base     {s['range_pct']:.1f}% range over 2h
{tick(c['greens'])} Green candles  {s['greens']}/12 recent 5m candles
{tick(c['compression'])} Compression    candles are {s['compression']*100:.0f}% of their earlier size
{tick(c['higher_lows'])} Higher lows    {'yes' if c['higher_lows'] else 'no'}
{tick(c['volume'])} Volume pace    {s['vol_up']:.1f}x the earlier pace
🎯 Breakout level {fmt_price(s['breakout'])}  ({level_txt})
💸 Funding        {funding:+.4f}% per settlement
📊 24h            {chg24:+.1f}%   turnover {fmt_usd(t.get('turnover24h'))}
━━━━━━━━━━━━━━━━━━━━━━━━
⏰ {now_utc()} UTC  ·  pattern score {s['score']}/4
Watchlist only, NOT a trigger. Many setups never pump. Wait for ⚡ PUMP STARTING.
NFA · DYOR · Size accordingly"""

# ──────────────────────────────────────────────────────────────
#  MAIN LOOP
# ──────────────────────────────────────────────────────────────
def in_range_coins(tickers, allowed):
    """Cheap first pass using only the one tickers call. Returns {symbol: (ticker, price)}."""
    out = {}
    for t in tickers:
        sym = t.get("symbol", "")
        if sym not in allowed or sym in EXCLUDE:
            continue
        price = fnum(t.get("lastPrice"))
        if not (PRICE_MIN <= price <= PRICE_MAX) or price <= 0:
            continue
        if fnum(t.get("turnover24h")) < MIN_TURNOVER_24H:
            continue
        bid, ask = fnum(t.get("bid1Price")), fnum(t.get("ask1Price"))
        if bid > 0 and ask > 0 and (ask - bid) / bid * 100 > MAX_SPREAD_PCT:
            continue
        out[sym] = (t, price)
    return out

def pick_candidates(coins):
    """5-minute backup: strongest 1h movers first."""
    cands = []
    for sym, (t, price) in coins.items():
        prev1h = fnum(t.get("prevPrice1h"))
        pre = (price / prev1h - 1) * 100 if prev1h > 0 else None
        if pre is not None and pre < PREFILTER_1H_PCT:
            continue
        rank = pre if pre is not None else fnum(t.get("price24hPcnt")) * 100
        cands.append((rank, sym, t, price))
    cands.sort(key=lambda c: c[0], reverse=True)
    return cands[:MAX_CANDIDATES]

def main():
    if not WEBHOOK_URL:
        print("❌ Set EARLY_WEBHOOK_URL (or DISCORD_WEBHOOK_URL) in Railway Variables")
        raise SystemExit(1)

    print("=" * 60)
    print("  ⚡ EARLY PUMP SCANNER v2 — Bybit low-price perpetuals")
    print(f"  Price range   : ${PRICE_MIN} to ${PRICE_MAX}")
    print(f"  Sensitivity   : {SENSITIVITY}  -> {P}")
    print(f"  LIVE trigger  : +{P['fast_pct']}% within 1-3 min, {P['fast_vol']}x 1-minute volume")
    print(f"  Setup watch   : {'ON' if ENABLE_SETUP else 'OFF'}"
          f"{' (own channel)' if WATCH_URL != WEBHOOK_URL else ' (same channel)'}")
    print(f"  Scan interval : {SCAN_INTERVAL}s   Cooldown: {COOLDOWN_SEC // 60} min")
    print("=" * 60)

    if os.environ.get("SEND_STARTUP_TEST", "").strip().lower() == "true":
        send_discord(f"🧪 **TEST — Early Pump Scanner v2 is online**\n"
                     f"Range ≤ ${PRICE_MAX} · mode {SENSITIVITY}\n⏰ {now_utc()} UTC")
        if WATCH_URL != WEBHOOK_URL:
            send_discord(f"🧪 **TEST — Setup watch channel connected**\n⏰ {now_utc()} UTC", url=WATCH_URL)

    instruments, instruments_at = {}, 0.0
    last_alert, last_setup = {}, {}
    pump_times, setup_times = [], []     # timestamps of recent alerts, for the hourly caps
    setup_idx = 0

    while True:
        try:
            scan_start = time.time()
            now = scan_start

            if not instruments or now - instruments_at > 3600:
                fresh = fetch_instruments()
                if fresh:
                    instruments, instruments_at = fresh, now
                    print(f"[INFO] {len(instruments)} tradable USDT perpetuals loaded")

            tickers = fetch_tickers()
            if not tickers or not instruments:
                print("[WARN] No data returned, retrying next cycle")
                time.sleep(SCAN_INTERVAL)
                continue

            coins = in_range_coins(tickers, instruments)
            for sym, (t, price) in coins.items():
                record_tick(sym, price, now)
            for sym in [s for s in price_hist if s not in coins]:
                del price_hist[sym]                       # coin left the range / list

            pump_times = [x for x in pump_times if now - x < 3600]
            setup_times = [x for x in setup_times if now - x < 3600]
            alerts = 0
            live_hits = 0

            def can_alert():
                return alerts < MAX_ALERTS_PER_SCAN and len(pump_times) < MAX_ALERTS_PER_HOUR

            def fire(symbol, t, price, m, live):
                nonlocal alerts
                d5, d1h = fetch_oi_changes(symbol)
                launch = instruments.get(symbol, 0)
                listed_days = (time.time() * 1000 - launch) / 86_400_000 if launch else None
                msg = build_pump_message(symbol, price, t, m, d5, d1h, listed_days, live)
                tag = "LIVE" if live else "5m"
                print(f"  🚨 [{tag}] {symbol} {price}  vol {m['spike']:.1f}x")
                if send_discord(msg):
                    last_alert[symbol] = time.time()
                    pump_times.append(time.time())
                    alerts += 1
                    time.sleep(1)

            # ── 1) LIVE: price jumping right now ──
            triggers = []
            for sym, (t, price) in coins.items():
                trig = fast_trigger(sym, price, now)
                if trig:
                    triggers.append((trig[1], sym, t, price, trig))
            triggers.sort(key=lambda x: x[0], reverse=True)
            for _, sym, t, price, trig in triggers:
                if not can_alert():
                    break
                if now - last_alert.get(sym, 0) < COOLDOWN_SEC:
                    continue
                bars1 = fetch_bars(sym, "1", 40)
                time.sleep(KLINE_DELAY)
                bars5 = fetch_bars(sym, "5", 60)
                time.sleep(KLINE_DELAY)
                m = evaluate_live(price, bars1, bars5, trig)
                if m:
                    live_hits += 1
                    fire(sym, t, price, m, live=True)

            # ── 2) 5-minute confirmed backup ──
            cands = pick_candidates(coins)
            for _, sym, t, price in cands:
                if not can_alert():
                    break
                if time.time() - last_alert.get(sym, 0) < COOLDOWN_SEC:
                    continue
                bars5 = fetch_bars(sym, "5", 60)
                time.sleep(KLINE_DELAY)
                m = evaluate_confirmed(price, bars5)
                if m:
                    fire(sym, t, price, m, live=False)

            # ── 3) 👀 setup watchlist (a few coins per scan, round-robin) ──
            setups = 0
            if ENABLE_SETUP:
                syms = sorted(coins)
                if syms:
                    batch = syms[setup_idx:setup_idx + SETUP_BATCH]
                    setup_idx = (setup_idx + SETUP_BATCH) % len(syms)
                    for sym in batch:
                        if len(setup_times) >= MAX_SETUP_PER_HOUR:
                            break
                        if (time.time() - last_setup.get(sym, 0) < SETUP_COOLDOWN_SEC
                                or time.time() - last_alert.get(sym, 0) < COOLDOWN_SEC):
                            continue
                        t, price = coins[sym]
                        bars5 = fetch_bars(sym, "5", 60)
                        time.sleep(KLINE_DELAY)
                        s = detect_setup(bars5)
                        if s:
                            print(f"  👀 [SETUP] {sym} score {s['score']}/4")
                            if send_discord(build_setup_message(sym, price, t, s),
                                            username="👀 Setup Watch", url=WATCH_URL):
                                last_setup[sym] = time.time()
                                setup_times.append(time.time())
                                setups += 1
                                time.sleep(1)

            print(f"[SCAN] {datetime.now(timezone.utc).strftime('%H:%M:%S')} UTC | "
                  f"{len(coins)} coins in range | live triggers {len(triggers)} (confirmed {live_hits}) | "
                  f"5m checked {len(cands)} | pump alerts {alerts} | setups {setups} | "
                  f"{time.time() - scan_start:.1f}s")

        except Exception as e:
            print(f"[ERROR] {e}")

        time.sleep(max(1, SCAN_INTERVAL - (time.time() - scan_start)))

if __name__ == "__main__":
    main()
