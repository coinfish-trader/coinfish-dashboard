import stub_env  # noqa: F401
import datetime as _dtmod
import news_sources as ns

ET = ns._ET_ZONE
ok = True
def check(label, got, expect):
    global ok
    good = got == expect
    ok = ok and good
    print(f"  {'ok  ' if good else 'FAIL'} {label}: got {got!r}" + ("" if good else f", want {expect!r}"))

def epoch(y, m, d, hh=9, mm=30):
    return int(_dtmod.datetime(y, m, d, hh, mm, tzinfo=ET).timestamp())

def payload(bars, meta_price=None, meta_at=None):
    """bars: [(day, close_or_None)]"""
    return {"chart": {"result": [{
        "timestamp": [epoch(*b[0]) for b in bars],
        "indicators": {"quote": [{"close": [b[1] for b in bars]}]},
        "meta": ({"regularMarketPrice": meta_price,
                  "regularMarketTime": epoch(*meta_at)} if meta_price is not None else {}),
    }]}}

class Resp:
    status_code = 200
    def __init__(self, body): self._b = body
    def json(self): return self._b

def serve(body, status=200):
    def _get(*a, **k):
        r = Resp(body); r.status_code = status; return r
    ns._session.get = _get

# The real shape on 2026-12-23: Dec 22 completed but its close is null,
# and meta carries that session's close stamped 16:00.
BROKEN = [((2026,12,18), 337.76), ((2026,12,21), 342.01), ((2026,12,22), None)]

print("=== _yahoo_daily_closes ===")
serve(payload(BROKEN, meta_price=341.54, meta_at=(2026,12,22,16,0)))
(rows, holes), err = ns._yahoo_daily_closes("AAPL")
check("null bar backfilled from meta", rows[-1], (_dtmod.date(2026,12,22), 341.54))
check("no hole left once filled", holes, [])
check("rows are oldest-first", [r[0].day for r in rows], [18, 21, 22])

print("\n=== the backfill refuses anything it cannot place ===")
serve(payload(BROKEN, meta_price=341.54, meta_at=(2026,12,23,11,0)))   # today, mid-session
(rows, holes), err = ns._yahoo_daily_closes("AAPL")
check("meta from a different day is not used", [h.day for h in holes], [22])
check("and the hole stays a hole", [r[0].day for r in rows], [18, 21])

serve(payload(BROKEN, meta_price=341.54, meta_at=(2026,12,22,11,0)))   # right day, session open
(rows, holes), err = ns._yahoo_daily_closes("AAPL")
check("meta from before the bell is not used", [h.day for h in holes], [22])

serve(payload(BROKEN))                                                  # no meta at all
(rows, holes), err = ns._yahoo_daily_closes("AAPL")
check("no meta -> no backfill, no crash", ([r[0].day for r in rows], [h.day for h in holes]), ([18, 21], [22]))

print("\n=== _yf_prev_close_retry (today = 2026-12-23, pre-market) ===")
real_dt = ns._dt
class Pinned(real_dt):
    @classmethod
    def now(cls, tz=None): return real_dt(2026, 12, 23, 8, 10, tzinfo=tz)
    @classmethod
    def fromtimestamp(cls, ts, tz=None): return real_dt.fromtimestamp(ts, tz)
ns._dt = Pinned
serve(payload(BROKEN, meta_price=341.54, meta_at=(2026,12,22,16,0)))
close, err = ns._yf_prev_close_retry("AAPL")
check("uses Dec 22's real close, not Dec 21's", (close, err), (341.54, None))

# Mid-session: meta now describes TODAY, so the Dec 22 hole is unreachable
# through it and the intraday rescue has to cover the gap.
LIVE = BROKEN + [((2026,12,23), 345.00)]
serve(payload(LIVE, meta_price=345.00, meta_at=(2026,12,23,11,0)))
ns._yahoo_session_close = lambda t, d, **k: 341.55 if d == _dtmod.date(2026,12,22) else None
close, err = ns._yf_prev_close_retry("AAPL")
check("mid-session: hole filled from intraday, not from Dec 21", close, 341.55)

# The whole point: Dec 21 is 4.8% away from Dec 22 on some names, so a
# baseline that slides back a session invents a move that never happened.
ns._yahoo_session_close = lambda t, d, **k: None
close, err = ns._yf_prev_close_retry("AAPL", retries=1, base_delay=0)
check("rescue fails -> error, NEVER Dec 21's close", (close, err), (None, "no close for 2026-12-22"))

# And today's in-progress bar is still never the baseline.
CLEAN = [((2026,12,21), 342.01), ((2026,12,22), 341.54), ((2026,12,23), 345.00)]
serve(payload(CLEAN, meta_price=345.00, meta_at=(2026,12,23,11,0)))
close, err = ns._yf_prev_close_retry("AAPL")
check("in-progress bar skipped when data is healthy", (close, err), (341.54, None))
ns._dt = real_dt

print("\n=== _yf_daily_close_pair_retry ===")
serve(payload(BROKEN, meta_price=341.54, meta_at=(2026,12,22,16,0)))
today, prior, err = ns._yf_daily_close_pair_retry("AAPL")
check("last two completed closes", (today, prior, err), (341.54, 342.01, None))

print("\n=== failure paths degrade, never guess ===")
serve({}, status=500)
check("HTTP 500 -> error, no number", ns._yf_prev_close_retry("AAPL", retries=1, base_delay=0)[0], None)
serve(payload([((2026,12,22), None)], meta_price=None))
check("every bar null -> error, no number", ns._yf_prev_close_retry("AAPL", retries=1, base_delay=0)[0], None)
def boom(*a, **k): raise RuntimeError("network down")
ns._session.get = boom
check("exception -> error, no number", ns._yf_prev_close_retry("AAPL", retries=1, base_delay=0)[0], None)

print("\nALL PASS" if ok else "\nSOME CHECKS FAILED")
