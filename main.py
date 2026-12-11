"""
Low-Price EARLY PUMP Scanner  (Bybit USDT perpetuals)
=====================================================
Goal: catch low-priced coins at the START of a pump, not at the top.

What it does every ~20 seconds:
  1. Pulls every Bybit USDT perpetual in ONE call (price, 24h turnover, funding, OI).
  2. Keeps only coins priced between PRICE_MIN and PRICE_MAX (default: up to $0.06).
  3. For the few coins that are moving, looks at the last hour of 5-minute candles.
  4. Alerts when price jumps AND volume surges AND the coin is not already extended.

No Bybit API key is needed (public market data only).

Environment variables (set in Railway -> Variables):
  EARLY_WEBHOOK_URL    Discord webhook for this bot's own channel (falls back to
                       DISCORD_WEBHOOK_URL if not set)
  SENSITIVITY          early | balanced | strict      (default: balanced)
  PRICE_MAX            highest coin price to scan      (default: 0.06)
  PRICE_MIN            lowest coin price to scan       (default: 0)
  SEND_STARTUP_TEST    set to "true" to post a test message on start
  BYBIT_BASE_URL       only if you need to switch API domain (default api.bytick.com)

NFA - this is a scanner, not advice. Pumps reverse fast; size small.
"""

import os
import time
import requests
from datetime import datetime, timezone

# ──────────────────────────────────────────────────────────────
#  SETTINGS
# ──────────────────────────────────────────────────────────────
BASE_URL    = os.environ.get("BYBIT_BASE_URL", "https://api.bytick.com").rstrip("/")
WEBHOOK_URL = os.environ.get("EARLY_WEBHOOK_URL") or os.environ.get("DISCORD_WEBHOOK_URL")

PRICE_MAX = float(os.environ.get("PRICE_MAX", "0.06"))   # only coins at or below this price
PRICE_MIN = float(os.environ.get("PRICE_MIN", "0"))      # optional floor

# How early / how strict. "early" = most alerts, "strict" = fewest.
#   m15 / m30 / m1h = % price rise needed over the last 15 min / 30 min / 1 hour (ANY one is enough)
#   vol             = volume of the last 15 min must be this many times the normal 15-min volume
PRESETS = {
    "early":    {"m15": 4.0, "m30": 6.0,  "m1h": 8.0,  "vol": 2.5},
    "balanced": {"m15": 6.0, "m30": 9.0,  "m1h": 12.0, "vol": 3.0},
    "strict":   {"m15": 8.0, "m30": 12.0, "m1h": 16.0, "vol": 4.0},
}
SENSITIVITY = os.environ.get("SENSITIVITY", "balanced").strip().lower()
if SENSITIVITY not in PRESETS:
    print(f"⚠️  Unknown SENSITIVITY '{SENSITIVITY}', using 'balanced'")
    SENSITIVITY = "balanced"
P = PRESETS[SENSITIVITY]

# Safety filters (these are what keep it from alerting on junk or on tops)
MIN_TURNOVER_24H     = 250_000   # coin must trade at least this many USDT per day
MIN_RECENT_FLOW_15M  = 15_000    # and at least this many USDT in the last 15 min
MAX_SPREAD_PCT       = 1.5       # skip coins whose bid/ask gap is wider than this %
MAX_EXT_2H           = 35.0      # skip if already up more than this % over the last 2 hours
NOT_FADING_PCT       = 3.0       # price must be within this % of its 15-min high (not fading)
PREFILTER_1H_PCT     = 1.5       # quick filter: ignore coins up less than this % vs 1h ago
MIN_BARS             = 36        # need ~3h of 5-minute candles to judge "normal" volume

# Behaviour
SCAN_INTERVAL        = 20        # seconds between scans
COOLDOWN_SEC         = 1800      # same coin can't alert again for 30 minutes
MAX_CANDIDATES       = 60        # max coins to examine in detail per scan
MAX_ALERTS_PER_SCAN  = 5         # flood protection
KLINE_DELAY          = 0.12      # seconds between candle requests (stay under rate limits)
EXCLUDE              = set()     # symbols to never alert on, e.g. {"FOOUSDT"}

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
def send_discord(msg, username="⚡ Early Pump Scanner"):
    if not WEBHOOK_URL:
        print("  [!] No webhook set")
        return False
    try:
        r = requests.post(WEBHOOK_URL, json={"content": msg, "username": username}, timeout=10)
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
                      "In Railway: service Settings -> Region -> pick a non-US region, then redeploy.")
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

def fetch_bars(symbol):
    """Last ~5 hours of 5-minute candles, OLDEST FIRST.
    Each bar: [start, open, high, low, close, volume, turnover_usdt]. Last bar is still forming."""
    res = api_get("/v5/market/kline", {"category": "linear", "symbol": symbol,
                                       "interval": "5", "limit": 60})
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
#  DETECTION
# ──────────────────────────────────────────────────────────────
def evaluate(price, bars):
    """Decide if this coin is at the START of a pump.
    Returns a dict of measurements if it qualifies, otherwise None."""
    if len(bars) < MIN_BARS or price <= 0:
        return None

    # price rise over the last 15m / 30m / 1h / 2h (reference = open of the bar that far back)
    def rise(n):
        ref = bars[-n][1]
        return (price - ref) / ref * 100 if ref > 0 else 0.0
    m15, m30, m1h, m2h = rise(3), rise(6), rise(12), rise(24)

    if not (m15 >= P["m15"] or m30 >= P["m30"] or m1h >= P["m1h"]):
        return None

    # volume surge: last 15 min of USDT flow vs the normal 15-min flow over the prior 2.5 hours
    recent_flow = sum(b[6] for b in bars[-3:])
    base_bars   = bars[-33:-3]
    base_flow   = (sum(b[6] for b in base_bars) / len(base_bars)) * 3 if base_bars else 0
    spike       = recent_flow / base_flow if base_flow > 0 else 0
    if spike < P["vol"] or recent_flow < MIN_RECENT_FLOW_15M:
        return None

    # not already a top: limit how far it has run in the last 2 hours
    if m2h > MAX_EXT_2H:
        return None

    # not fading: price must still be near its recent high
    recent_high = max(b[2] for b in bars[-3:])
    if price < recent_high * (1 - NOT_FADING_PCT / 100):
        return None

    base_low = min(b[3] for b in bars[-27:-3])     # lowest point of the 2h before the move
    return {"m15": m15, "m30": m30, "m1h": m1h, "m2h": m2h,
            "spike": spike, "flow": recent_flow, "base_low": base_low}

def build_message(symbol, price, t, m, d5, d1h, listed_days):
    base_dist = (price - m["base_low"]) / price * 100 if price > 0 else 0
    funding   = fnum(t.get("fundingRate")) * 100
    chg24     = fnum(t.get("price24hPcnt")) * 100
    oi_val    = fnum(t.get("openInterestValue"))
    oi_5m     = f"{d5:+.2f}%" if d5 is not None else "n/a"
    oi_1h     = f"{d1h:+.1f}%" if d1h is not None else "n/a"
    oi_note   = " ✅ building" if (d1h is not None and d1h >= 3) else ""
    new_line  = f"\n🆕 Listed {int(listed_days)} days ago" if listed_days is not None and listed_days <= 30 else ""
    fund_note = " (shorts paying)" if funding < -0.005 else ""

    return f"""⚡ **EARLY PUMP — {symbol}**
━━━━━━━━━━━━━━━━━━━━━━━━
💰 Price        {fmt_price(price)}  (low-price zone ≤ ${PRICE_MAX})
📈 Move         {m['m15']:+.1f}% / 15m   {m['m30']:+.1f}% / 30m   {m['m1h']:+.1f}% / 1h
⚡ Volume       {m['spike']:.1f}x normal  (last 15m flow {fmt_usd(m['flow'])})
📏 Extension    {m['m2h']:+.1f}% over 2h  (alerts stop above +{MAX_EXT_2H:.0f}%)
🛡 Base low     {fmt_price(m['base_low'])}  ({base_dist:.1f}% below price)
💸 Funding      {funding:+.4f}% per settlement{fund_note}
📦 OI           {oi_5m} (5m)   {oi_1h} (1h){oi_note}   total {fmt_usd(oi_val)}
📊 24h          {chg24:+.1f}%   turnover {fmt_usd(t.get('turnover24h'))}{new_line}
━━━━━━━━━━━━━━━━━━━━━━━━
⏰ {now_utc()} UTC  ·  mode: {SENSITIVITY}
Early alert, not a buy signal. Check the chart before acting.
NFA · DYOR · Size accordingly"""

# ──────────────────────────────────────────────────────────────
#  MAIN LOOP
# ──────────────────────────────────────────────────────────────
def pick_candidates(tickers, allowed):
    """Cheap first pass using only the one tickers call."""
    cands = []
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
        prev1h = fnum(t.get("prevPrice1h"))
        pre = (price / prev1h - 1) * 100 if prev1h > 0 else None
        if pre is not None and pre < PREFILTER_1H_PCT:
            continue
        # rank strongest movers first; if the 1h price is missing, fall back to the 24h change
        rank = pre if pre is not None else fnum(t.get("price24hPcnt")) * 100
        cands.append((rank, sym, t, price))
    cands.sort(key=lambda c: c[0], reverse=True)      # strongest movers first
    return cands[:MAX_CANDIDATES]

def main():
    if not WEBHOOK_URL:
        print("❌ Set EARLY_WEBHOOK_URL (or DISCORD_WEBHOOK_URL) in Railway Variables")
        raise SystemExit(1)

    print("=" * 56)
    print("  ⚡ EARLY PUMP SCANNER — Bybit low-price perpetuals")
    print(f"  Price range   : ${PRICE_MIN} to ${PRICE_MAX}")
    print(f"  Sensitivity   : {SENSITIVITY}  -> {P}")
    print(f"  Safety        : min 24h turnover {fmt_usd(MIN_TURNOVER_24H)}, "
          f"max 2h extension {MAX_EXT_2H}%, max spread {MAX_SPREAD_PCT}%")
    print(f"  Scan interval : {SCAN_INTERVAL}s   Cooldown: {COOLDOWN_SEC // 60} min")
    print("=" * 56)

    if os.environ.get("SEND_STARTUP_TEST", "").strip().lower() == "true":
        send_discord(f"🧪 **TEST — Early Pump Scanner is online**\n"
                     f"Range ≤ ${PRICE_MAX} · mode {SENSITIVITY}\n⏰ {now_utc()} UTC")

    instruments, instruments_at = {}, 0.0
    last_alert = {}

    while True:
        try:
            scan_start = time.time()

            if not instruments or scan_start - instruments_at > 3600:
                fresh = fetch_instruments()
                if fresh:
                    instruments, instruments_at = fresh, scan_start
                    print(f"[INFO] {len(instruments)} tradable USDT perpetuals loaded")

            tickers = fetch_tickers()
            if not tickers or not instruments:
                print("[WARN] No data returned, retrying next cycle")
                time.sleep(SCAN_INTERVAL)
                continue

            cands = pick_candidates(tickers, instruments)
            in_range = sum(1 for t in tickers
                           if t.get("symbol") in instruments
                           and PRICE_MIN <= fnum(t.get("lastPrice")) <= PRICE_MAX)
            alerts = 0

            for _, symbol, t, price in cands:
                if alerts >= MAX_ALERTS_PER_SCAN:
                    break
                if time.time() - last_alert.get(symbol, 0) < COOLDOWN_SEC:
                    continue

                bars = fetch_bars(symbol)
                time.sleep(KLINE_DELAY)
                m = evaluate(price, bars)
                if not m:
                    continue

                d5, d1h = fetch_oi_changes(symbol)
                launch = instruments.get(symbol, 0)
                listed_days = (time.time() * 1000 - launch) / 86_400_000 if launch else None
                msg = build_message(symbol, price, t, m, d5, d1h, listed_days)
                print(f"  🚨 {symbol} {m['m15']:+.1f}%/15m  vol {m['spike']:.1f}x")
                if send_discord(msg):
                    last_alert[symbol] = time.time()
                    alerts += 1
                    time.sleep(1)

            print(f"[SCAN] {datetime.now(timezone.utc).strftime('%H:%M:%S')} UTC | "
                  f"{in_range} coins in range | {len(cands)} examined | {alerts} alert(s) | "
                  f"{time.time() - scan_start:.1f}s")

        except Exception as e:
            print(f"[ERROR] {e}")

        time.sleep(SCAN_INTERVAL)

if __name__ == "__main__":
    main()
