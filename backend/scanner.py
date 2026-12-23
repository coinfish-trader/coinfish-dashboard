import os
import re
import time
import json
import math
import threading
import urllib.request
import numpy as np
from pathlib import Path
from datetime import datetime, date, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed

import yfinance as yf


# ---------------------------------------------------------------------------
# THE COINFISH 50
# Rules: exactly 50 names, at least 5 in every sector (enforced by the check
# below SECTORS). Large, liquid, optionable US stocks only.
# ---------------------------------------------------------------------------
WATCHLIST = [
    # Technology (13)
    "NVDA", "AMD", "AAPL", "AMZN", "GOOGL", "META", "MSFT", "NFLX", "ORCL", "AVGO", "TSLA", "CRM", "MU",
    # Financials (11)
    "JPM", "BAC", "GS", "AXP", "SCHW", "MS", "WFC", "C", "V", "MA", "PYPL",
    # Energy (5)
    "XOM", "CVX", "OXY", "COP", "SLB",
    # Healthcare (5)
    "LLY", "ABBV", "JNJ", "MRK", "UNH",
    # Consumer (11)
    "COST", "HD", "WMT", "MCD", "LOW", "NKE", "DIS", "SBUX", "TGT", "GM", "ABNB",
    # Industrials / Defense / Transport (5)
    "BA", "GE", "HON", "CAT", "UBER",
]

COMPANY_NAMES = {
    "NVDA": "NVIDIA Corp", "TSLA": "Tesla Inc", "AAPL": "Apple Inc",
    "AMD": "Advanced Micro Devices", "AMZN": "Amazon.com", "GOOGL": "Alphabet Inc",
    "NFLX": "Netflix Inc", "MSFT": "Microsoft Corp", "ORCL": "Oracle Corp",
    "META": "Meta Platforms", "CRM": "Salesforce Inc", "MU": "Micron Technology",
    "BAC": "Bank of America", "WFC": "Wells Fargo",
    "C": "Citigroup Inc", "JPM": "JPMorgan Chase", "MS": "Morgan Stanley",
    "SCHW": "Charles Schwab", "AXP": "American Express",
    "GS": "Goldman Sachs", "PYPL": "PayPal Holdings",
    "XOM": "ExxonMobil", "CVX": "Chevron Corp",
    "OXY": "Occidental Petroleum", "COP": "ConocoPhillips", "SLB": "SLB (Schlumberger)",
    "MRK": "Merck & Co", "JNJ": "Johnson & Johnson",
    "ABBV": "AbbVie Inc", "LLY": "Eli Lilly", "UNH": "UnitedHealth Group",
    "WMT": "Walmart Inc", "NKE": "Nike Inc", "DIS": "Walt Disney Co",
    "SBUX": "Starbucks Corp", "HD": "Home Depot", "TGT": "Target Corp",
    "LOW": "Lowe's Companies", "COST": "Costco Wholesale", "MCD": "McDonald's Corp",
    "HON": "Honeywell International", "BA": "Boeing Co",
    "GE": "GE Aerospace", "CAT": "Caterpillar Inc",
    "AVGO": "Broadcom Inc", "V": "Visa Inc", "MA": "Mastercard Inc",
    "UBER": "Uber Technologies", "GM": "General Motors", "ABNB": "Airbnb Inc",
}

SECTORS = {
    "Tech":        ["NVDA", "AMD", "AAPL", "AMZN", "GOOGL", "META", "MSFT", "NFLX", "ORCL", "AVGO", "TSLA", "CRM", "MU"],
    "Financials":  ["JPM", "BAC", "GS", "AXP", "SCHW", "MS", "WFC", "C", "V", "MA", "PYPL"],
    "Energy":      ["XOM", "CVX", "OXY", "COP", "SLB"],
    "Healthcare":  ["LLY", "ABBV", "JNJ", "MRK", "UNH"],
    "Consumer":    ["COST", "HD", "WMT", "MCD", "LOW", "NKE", "DIS", "SBUX", "TGT", "GM", "ABNB"],
    "Industrials": ["BA", "GE", "HON", "CAT", "UBER"],
}

# Coinfish 50 rule check. Logs loudly instead of crashing the server.
WATCHLIST_SIZE = 50
SECTOR_MIN = 5
_wl_problems = []
if len(WATCHLIST) != WATCHLIST_SIZE or len(set(WATCHLIST)) != len(WATCHLIST):
    _wl_problems.append(f"watchlist has {len(set(WATCHLIST))} unique names, needs {WATCHLIST_SIZE}")
for _s, _t in SECTORS.items():
    if len(_t) < SECTOR_MIN:
        _wl_problems.append(f"{_s} has {len(_t)} names, needs {SECTOR_MIN}+")
if set(t for v in SECTORS.values() for t in v) != set(WATCHLIST):
    _wl_problems.append("SECTORS and WATCHLIST don't match")
if [t for t in WATCHLIST if t not in COMPANY_NAMES]:
    _wl_problems.append("missing company names")
for _p in _wl_problems:
    print(f"[coinfish-50] RULE BROKEN: {_p}", flush=True)


# ---------------------------------------------------------------------------
# Implied volatility source: CBOE delayed quotes (free, no login)
#
# CBOE publishes a 30-day implied volatility (IV30) for every optionable
# stock. Same measure as IBKR's "Opt. Implied Volatility". 15-min delayed.
#
# Premium richness is scored two ways:
#   IV/HV   -- IV30 vs. 30-day realized (historical) volatility. Works from
#              the first scan. > 1.0 means options are priced for more
#              movement than the stock is actually delivering.
#   IV rank -- where today's IV30 sits in its own 52-week range. Built from
#              daily IV30 readings stored on disk. Shown once there are
#              IV_RANK_MIN_DAYS readings.
# ---------------------------------------------------------------------------
CBOE_QUOTE_URL = "https://cdn.cboe.com/api/global/delayed_quotes/quotes/{sym}.json"
IV_RANK_MIN_DAYS = 20

# IV/HV thresholds (premium points)
IVHV_FLOOR  = 1.00   # below this, no premium points at all
IVHV_STRONG = 1.25   # +2
IVHV_OK     = 1.10   # +1


def _history_dir():
    """Persistent storage: Railway volume if attached, else this folder."""
    d = (os.environ.get("IV_HISTORY_DIR")
         or os.environ.get("RAILWAY_VOLUME_MOUNT_PATH")
         or str(Path(__file__).parent))
    Path(d).mkdir(parents=True, exist_ok=True)
    return Path(d)


_IV_HISTORY_PATH = _history_dir() / "iv_history.json"
_history_lock = threading.Lock()


def _load_iv_history():
    try:
        if _IV_HISTORY_PATH.exists():
            with open(_IV_HISTORY_PATH) as f:
                data = json.load(f)
                if isinstance(data, dict) and data.get("_source") == "cboe_iv30":
                    return data
    except Exception:
        pass
    # Old Black-Scholes readings are not comparable to CBOE IV30; start clean.
    return {"_source": "cboe_iv30"}


def _save_iv_history(hist):
    tmp = _IV_HISTORY_PATH.with_suffix(".tmp")
    with open(tmp, "w") as f:
        json.dump(hist, f)
    os.replace(tmp, _IV_HISTORY_PATH)


def record_iv_readings(readings):
    """readings: {ticker: (session_date_iso, iv30_pct)}. One value per ticker per session."""
    if not readings:
        return
    cutoff = (date.today() - timedelta(days=366)).isoformat()
    with _history_lock:
        lockf = open(_IV_HISTORY_PATH.with_suffix(".lock"), "w")
        try:
            try:
                import fcntl  # cross-process lock (gunicorn runs 2 workers)
                fcntl.flock(lockf, fcntl.LOCK_EX)
            except ImportError:
                pass
            hist = _load_iv_history()
            for tk, (d, iv) in readings.items():
                entries = [e for e in hist.get(tk, []) if e[0] != d and e[0] >= cutoff]
                entries.append([d, round(float(iv), 3)])
                entries.sort(key=lambda e: e[0])
                hist[tk] = entries
            _save_iv_history(hist)
        finally:
            lockf.close()


def iv_rank_from_history(ticker, current_iv, hist=None):
    """Returns (rank_pct or None, n_days)."""
    if hist is None:
        hist = _load_iv_history()
    entries = hist.get(ticker, [])
    n = len(entries)
    if n < IV_RANK_MIN_DAYS:
        return None, n
    ivs = [v for _, v in entries]
    lo, hi = min(ivs), max(ivs)
    if hi <= lo:
        return 50.0, n
    rank = (current_iv - lo) / (hi - lo) * 100.0
    return round(min(max(rank, 0.0), 100.0), 1), n


# CBOE's CDN rejects bursts of parallel requests (HTTP 429) but is fine with
# a steady sequential stream. All CBOE calls go through one lane, spaced out.
_CBOE_LOCK = threading.Lock()
_CBOE_MIN_GAP = 0.35          # seconds between request starts
_cboe_last = [0.0]


def _cboe_get(url, timeout=30, retries=5):
    """GET + parse JSON from CBOE: one request at a time, paced, backoff on 429/5xx."""
    import random
    import urllib.error
    last = None
    for attempt in range(retries + 1):
        try:
            with _CBOE_LOCK:
                wait = _cboe_last[0] + _CBOE_MIN_GAP - time.time()
                if wait > 0:
                    time.sleep(wait)
                _cboe_last[0] = time.time()
                req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (coinfish-scanner)"})
                with urllib.request.urlopen(req, timeout=timeout) as r:
                    return json.load(r)
        except urllib.error.HTTPError as exc:
            last = exc
            if exc.code not in (429, 500, 502, 503, 504):
                raise
        except Exception as exc:
            last = exc
        time.sleep(min(30, 2 ** (attempt + 1)) + random.random())
    raise last


# Last good CBOE reading per ticker, kept on the volume. If CBOE still refuses
# a ticker after retries, the scanner shows the prior reading, marked stale,
# instead of a blank row.
_CBOE_LAST_PATH = _history_dir() / "cboe_last.json"
_cboe_last_lock = threading.Lock()


def _cboe_last_load():
    try:
        with open(_CBOE_LAST_PATH) as f:
            return json.load(f)
    except Exception:
        return {}


def _cboe_last_save(ticker, rec):
    with _cboe_last_lock:
        d = _cboe_last_load()
        d[ticker] = rec
        tmp = _CBOE_LAST_PATH.with_suffix(".tmp")
        try:
            with open(tmp, "w") as f:
                json.dump(d, f)
            os.replace(tmp, _CBOE_LAST_PATH)
        except Exception:
            pass


def fetch_cboe_quote(ticker, timeout=10):
    """Returns dict(price, iv30, session_date) or raises."""
    d = _cboe_get(CBOE_QUOTE_URL.format(sym=ticker.replace("-", ".")), timeout=timeout)["data"]
    return _parse_cboe_header(d)


def _parse_cboe_header(d):
    """IV30 / price / session date from the top of a CBOE quote or chain payload."""
    iv30 = d.get("iv30")
    if iv30 is None or float(iv30) <= 0:
        raise ValueError("CBOE: no IV30")
    ltt = d.get("last_trade_time") or ""
    session = ltt[:10] if len(ltt) >= 10 else date.today().isoformat()
    return {
        "price":        float(d.get("current_price") or 0) or None,
        "iv30":         float(iv30),
        "session_date": session,
    }


def record_all_iv30():
    """Retired: CBOE blocks automated requests (403). IV now comes from IBKR."""
    return 0


def _record_all_iv30_cboe_retired():
    readings = {}
    def _one(tk):
        try:
            q = fetch_cboe_quote(tk)
            return tk, (q["session_date"], q["iv30"])
        except Exception:
            return tk, None
    with ThreadPoolExecutor(max_workers=8) as ex:
        for tk, val in ex.map(_one, WATCHLIST):
            if val:
                readings[tk] = val
    record_iv_readings(readings)
    return len(readings)


def fill_missing_close(ticker, df):
    """
    Yahoo sometimes returns the latest COMPLETED session with blank prices.
    Fill it from Yahoo's closing print, only if the print's timestamp proves it
    belongs to that session. Otherwise raise: never fall back a day silently.
    """
    if df is None or df.empty or not np.isnan(float(df["Close"].iloc[-1])):
        return df
    from zoneinfo import ZoneInfo
    et = ZoneInfo("America/New_York")
    missing = df.index[-1].date()
    now = datetime.now(et)
    if missing == now.date() and now.hour < 16:
        return df.iloc[:-1]          # today's bar just isn't populated yet
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}?range=5d&interval=1d"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=15) as r:
        meta = json.load(r)["chart"]["result"][0]["meta"]
    ts = datetime.fromtimestamp(meta["regularMarketTime"], et)
    if ts.date() != missing or ts.hour < 16:
        raise ValueError(f"Yahoo has no close for {missing}")
    df = df.copy()
    close = float(meta["regularMarketPrice"])
    i = df.index[-1]
    df.loc[i, "Close"] = close
    df.loc[i, "High"]  = max(close, float(meta.get("regularMarketDayHigh") or close))
    df.loc[i, "Low"]   = min(close, float(meta.get("regularMarketDayLow") or close))
    return df


def fetch_hv30(t):
    """30-session realized vol, annualized, in percent (matches IBKR HV window). Completed sessions only."""
    hist = t.history(period="3mo", auto_adjust=True)
    if hist is None or len(hist) < 32:
        return None
    closes = hist["Close"]
    try:
        last_idx = closes.index[-1]
        now_mkt = datetime.now(last_idx.tz)
        if last_idx.date() == now_mkt.date() and now_mkt.hour < 16:
            closes = closes.iloc[:-1]   # drop today's partial bar during market hours
    except Exception:
        pass
    log_ret = np.log(closes / closes.shift(1)).dropna().iloc[-30:]
    if len(log_ret) < 20:
        return None
    return float(log_ret.std() * math.sqrt(252) * 100.0)


# ---------------------------------------------------------------------------
# IBKR data (replaces CBOE, which started returning 403 in Nov 2026)
#
# A daily job pulls a snapshot for every ticker from the IBKR connector and
# stores it as compact JSON in the IBKR_VOL Railway variable:
#   {"asof":"YYYY-MM-DD","d":{TICKER:[price, iv%, hv%, iv_pctl_52w%, avg_call_vol, avg_put_vol]}}
# IV = IBKR "Opt. Implied Volatility" (30-day), HV = IBKR 30-day historical vol,
# percentile = IBKR 52-week IV percentile, P/C = average put vs call option volume.
# ---------------------------------------------------------------------------
IBKR_CONIDS = {
    "NVDA": 4815747, "AMD": 4391, "AAPL": 265598, "AMZN": 3691937, "GOOGL": 208813719,
    "META": 107113386, "MSFT": 272093, "NFLX": 15124833, "ORCL": 272800, "AVGO": 313130367,
    "TSLA": 76792991, "CRM": 29624264, "MU": 9939,
    "JPM": 1520593, "BAC": 10098, "GS": 4627828, "AXP": 4721, "SCHW": 11905, "MS": 2841574,
    "WFC": 10375, "C": 87335484, "V": 49462172, "MA": 38685693, "PYPL": 199169591,
    "XOM": 895178251, "CVX": 5684, "OXY": 10880, "COP": 10885, "SLB": 12200,
    "LLY": 9160, "ABBV": 118089500, "JNJ": 8719, "MRK": 70101545, "UNH": 13272,
    "COST": 272997, "HD": 7930, "WMT": 13824, "MCD": 9408, "LOW": 9199, "NKE": 10291,
    "DIS": 6459, "SBUX": 274105, "TGT": 6437,
    "BA": 4762, "GE": 498843743, "HON": 892744244, "CAT": 5437, "UBER": 365207014,
    "GM": 80986742, "ABNB": 459530964,
}


def _business_days_between(a, b):
    n, d = 0, a
    while d < b:
        d += timedelta(days=1)
        if d.weekday() < 5:
            n += 1
    return n


def ibkr_data():
    """Parsed IBKR_VOL plus a staleness flag (older than 1 business day)."""
    try:
        raw = json.loads(os.environ.get("IBKR_VOL") or "{}")
    except Exception:
        raw = {}
    asof = raw.get("asof")
    stale = True
    if asof:
        try:
            stale = _business_days_between(date.fromisoformat(asof), date.today()) > 1
        except Exception:
            pass
    return {"asof": asof, "d": raw.get("d") or {}, "stale": stale}


def _sector(ticker):
    for s, tickers in SECTORS.items():
        if ticker in tickers:
            return s
    return "Other"


def _get_price(t):
    """Resilient price fetch across yfinance versions."""
    try:
        fi = t.fast_info
        for attr in ("last_price", "regularMarketPrice", "previousClose"):
            val = getattr(fi, attr, None)
            if val and float(val) > 0:
                return float(val)
    except Exception:
        pass
    try:
        hist = t.history(period="1d")
        if not hist.empty:
            return float(hist["Close"].iloc[-1])
    except Exception:
        pass
    return None


# ---------------------------------------------------------------------------
# Put/call open interest ratio from CBOE's full option chain (free).
# Replaces yfinance, which returned 0, blank, or absurd OI on many tickers.
# Window: every expiration 1-60 days out, which covers the 30-45 DTE
# spreads this scanner is built for, and is consistent across names with
# and without weeklies. If the data looks incomplete, P/C is left blank
# and scores no points rather than being read as bullish.
# ---------------------------------------------------------------------------
CBOE_OPTIONS_URL = "https://cdn.cboe.com/api/global/delayed_quotes/options/{sym}.json"
PC_MAX_DTE  = 60
PC_MIN_OI   = 5000     # total call + put OI in window; below this, too thin to read
_OCC_RX = re.compile(r"^[A-Z.]+?(\d{6})([CP])\d{8}$")


def fetch_cboe_chain(ticker, timeout=30):
    """Full CBOE chain payload ('data' dict: iv30, current_price, options[...])."""
    return _cboe_get(CBOE_OPTIONS_URL.format(sym=ticker.replace("-", ".")), timeout=timeout)["data"]


def pc_ratio_from_chain(opts):
    """Returns (pc_ratio or None, error_or_None, total_oi)."""

    today = date.today()
    call_oi = put_oi = 0
    for o in opts:
        m = _OCC_RX.match(o.get("option", ""))
        if not m:
            continue
        try:
            dte = (datetime.strptime(m.group(1), "%y%m%d").date() - today).days
        except ValueError:
            continue
        if dte < 1 or dte > PC_MAX_DTE:
            continue
        oi = float(o.get("open_interest") or 0)
        if m.group(2) == "C":
            call_oi += oi
        else:
            put_oi += oi

    total = int(call_oi + put_oi)
    if call_oi <= 0 or put_oi <= 0 or total < PC_MIN_OI:
        return None, f"P/C skipped: thin or incomplete OI (calls {int(call_oi)}, puts {int(put_oi)})", total
    return round(put_oi / call_oi, 2), None, total


def fetch_earnings_status(ticker):
    """
    Returns (earnings_date_iso_or_None, status).
    status values:
      "clear"             -- earnings confirmed more than 21 days away (or > 7 days past)
      "earn_risk"         -- earnings within the next 1-24 days
      "vol_crushed"       -- earnings in the last 7 days (IV already collapsed)
      "earn_date_unknown" -- date not found or API error; treat as potentially risky
    """
    try:
        t = yf.Ticker(ticker)
        cal = t.calendar
        today = date.today()
        earnings_date = None

        if cal is None:
            return None, "earn_date_unknown"

        if isinstance(cal, dict):
            raw_dates = cal.get("Earnings Date")
            if raw_dates is not None:
                if hasattr(raw_dates, "__iter__") and not isinstance(raw_dates, str):
                    raw_dates = list(raw_dates)
                    raw = raw_dates[0] if raw_dates else None
                else:
                    raw = raw_dates
                if raw is not None:
                    if hasattr(raw, "date"):
                        earnings_date = raw.date()
                    elif isinstance(raw, date):
                        earnings_date = raw
                    elif isinstance(raw, str):
                        earnings_date = datetime.strptime(raw[:10], "%Y-%m-%d").date()
        else:
            try:
                if "Earnings Date" in cal.index:
                    row = cal.loc["Earnings Date"]
                    raw = row.iloc[0] if hasattr(row, "iloc") else row
                    if hasattr(raw, "date"):
                        earnings_date = raw.date()
            except Exception:
                pass

        if earnings_date is None:
            return None, "earn_date_unknown"

        delta = (earnings_date - today).days
        if delta < -7:
            status = "clear"
        elif -7 <= delta <= 0:
            status = "vol_crushed"
        elif 1 <= delta <= 24:   # 24d window — flag earnings risk within typical DTE range
            status = "earn_risk"
        else:
            status = "clear"

        return earnings_date.isoformat(), status

    except Exception:
        return None, "earn_date_unknown"



def premium_points(iv_hv, iv_rank):
    """
    Premium richness, 0-2: best of IV/HV and 52-week IV percentile.
    Floor: IV/HV under IVHV_FLOOR scores 0 no matter how high the percentile,
    because the stock is moving more than its options are priced for.
    """
    if iv_hv is not None and iv_hv < IVHV_FLOOR:
        return 0
    pts = 0
    if iv_hv is not None:
        if iv_hv >= IVHV_STRONG:
            pts = 2
        elif iv_hv >= IVHV_OK:
            pts = 1
    if iv_rank is not None:
        if iv_rank > 50:
            pts = max(pts, 2)
        elif iv_rank >= 35:
            pts = max(pts, 1)
    return pts


def compute_score(prem_pts, pc_ratio):
    score = prem_pts
    if pc_ratio is not None:
        if pc_ratio < 0.70:
            score += 2
        elif pc_ratio <= 0.80:
            score += 1
    return score


def compute_setup(iv30, prem_pts, pc_ratio):
    if iv30 is None:
        return "No Data"
    if prem_pts >= 2:
        if pc_ratio is not None and pc_ratio < 0.70:
            return "Bull put spread"
        if pc_ratio is not None and pc_ratio > 1.0:
            return "Bear call spread"
        return "High IV / neutral"
    return "Watch"


def scan_ticker(ticker):
    result = {
        "ticker":          ticker,
        "company":         COMPANY_NAMES.get(ticker, ticker),
        "sector":          _sector(ticker),
        "price":           None,
        "iv30":            None,
        "hv30":            None,
        "iv_hv":           None,
        "iv_rank":         None,
        "iv_rank_days":    0,
        "iv_source":       None,
        "premium_pts":     0,
        "pc_ratio":        None,
        "pc_source":       None,
        "earnings_date":   None,
        "earnings_status": "earn_date_unknown",
        "score":           0,
        "setup":           "No Data",
        "sources":         [],
        "errors":          [],
    }

    t = yf.Ticker(ticker)

    # IV, HV, 52-week IV percentile and P/C from the daily IBKR snapshot
    ib = ibkr_data()
    row = ib["d"].get(ticker)
    if row:
        price, iv, hv, pctl, avg_c, avg_p = row
        result["price"]     = price
        result["iv30"]      = iv
        result["hv30"]      = hv
        result["iv_rank"]   = pctl          # IBKR 52-week IV percentile
        result["iv_source"] = "ibkr"
        result["data_asof"] = ib["asof"]
        if hv:
            result["iv_hv"] = round(iv / hv, 2)
        if avg_c:
            result["pc_ratio"]  = round(avg_p / avg_c, 2)
            result["pc_source"] = "ibkr_avg_option_volume"
        result["sources"].append(f"IBKR snapshot ({ib['asof']})")
        if ib["stale"]:
            result["stale_date"] = ib["asof"]
            result["errors"].append(f"IBKR data is from {ib['asof']}; refresh pending")
    else:
        result["errors"].append("No IBKR data for this ticker yet")
        try:
            p = _get_price(t)
            if p:
                result["price"] = round(p, 2)
            hv = fetch_hv30(t)
            if hv:
                result["hv30"] = round(hv, 1)
        except Exception:
            pass

    earn_date, earn_status = fetch_earnings_status(ticker)
    result["earnings_date"]   = earn_date
    result["earnings_status"] = earn_status

    result["premium_pts"] = premium_points(result["iv_hv"], result["iv_rank"])
    result["score"] = compute_score(result["premium_pts"], result["pc_ratio"])
    result["setup"] = compute_setup(result["iv30"], result["premium_pts"], result["pc_ratio"])

    return result


def run_full_scan(progress_cb=None):
    results = []
    total = len(WATCHLIST)
    completed_count = [0]
    lock = threading.Lock()

    def _scan(ticker):
        r = scan_ticker(ticker)
        with lock:
            completed_count[0] += 1
            if progress_cb:
                progress_cb(ticker, completed_count[0], total, r)
        return r

    with ThreadPoolExecutor(max_workers=6) as ex:
        futures = {ex.submit(_scan, t): t for t in WATCHLIST}
        for fut in as_completed(futures):
            try:
                results.append(fut.result())
            except Exception as exc:
                t = futures[fut]
                results.append({
                    "ticker": t, "company": COMPANY_NAMES.get(t, t),
                    "sector": _sector(t), "price": None,
                    "iv30": None, "hv30": None, "iv_hv": None,
                    "iv_rank": None, "iv_rank_days": 0, "iv_source": None,
                    "premium_pts": 0,
                    "pc_ratio": None, "pc_source": None,
                    "earnings_date": None, "earnings_status": "earn_date_unknown",
                    "score": 0, "setup": "Error",
                    "sources": [], "errors": [str(exc)],
                })

    results.sort(key=lambda x: (x["score"], x["iv_hv"] or 0), reverse=True)

    # top_3: clean bull put setups, no earnings exposure
    top_3 = [
        r for r in results
        if r["setup"] == "Bull put spread"
        and r["earnings_status"] not in ("earn_risk", "vol_crushed", "earn_date_unknown")
        and r["score"] >= 3
    ][:3]

    earn_risk         = sum(1 for r in results if r["earnings_status"] == "earn_risk")
    vol_crushed       = sum(1 for r in results if r["earnings_status"] == "vol_crushed")
    earn_date_unknown = sum(1 for r in results if r["earnings_status"] == "earn_date_unknown")
    eligible          = sum(1 for r in results if r["earnings_status"] not in ("earn_risk", "vol_crushed", "earn_date_unknown"))
    rank_days         = max([r.get("iv_rank_days") or 0 for r in results] + [0])

    return {
        "scan_time":               datetime.now().isoformat(),
        "tickers_scanned":         len(results),
        "earnings_risk_count":     earn_risk,
        "vol_crushed_count":       vol_crushed,
        "earn_date_unknown_count": earn_date_unknown,
        "eligible_count":          eligible,
        "data_asof":               ibkr_data()["asof"],
        "data_stale":              ibkr_data()["stale"],
        "iv_rank_days":            rank_days,
        "iv_rank_min_days":        IV_RANK_MIN_DAYS,
        "ivhv_strong":             IVHV_STRONG,
        "ivhv_ok":                 IVHV_OK,
        "top_3":                   top_3,
        "results":                 results,
    }
