import stub_env  # noqa: F401
import news_sources as ns

ok = True
def check(label, got, expect):
    global ok
    good = got == expect
    ok = ok and good
    print(f"  {'ok  ' if good else 'FAIL'} {label}: got {got!r}" + ("" if good else f", want {expect!r}"))

# Real UMich values pulled 2026-12-23, so the fixtures match production shape.
UMCSENT = "DATE,UMCSENT\n" + "\n".join(
    f"2026-{m:02d}-01,{v}" for m, v in
    [(1,60.1),(2,58.4),(3,57.0),(4,55.2),(5,53.9),(6,52.8),
     (7,52.0),(8,51.7),(9,48.1),(10,48.0),(11,51.5)])
MICH = "DATE,MICH\n" + "\n".join(
    f"2026-{m:02d}-01,{v}" for m, v in
    [(6,4.1),(7,4.2),(8,4.0),(9,4.6),(10,4.7),(11,3.7)])

class Resp:
    def __init__(self, text, status=200): self.text, self.status_code = text, status

def serve(mapping, status=200):
    def _get(url, timeout=20):
        for sid, body in mapping.items():
            if f"id={sid}" in url:
                return Resp(body, status)
        return Resp("", 404)
    ns._fred_get = _get

print("=== fetch_monthly_macro ===")
serve({"UMCSENT": UMCSENT, "MICH": MICH})
tiles = {t["key"]: t for t in ns.fetch_monthly_macro()}
check("both tiles present", sorted(tiles), ["umich_infexp", "umich_sentiment"])

s = tiles["umich_sentiment"]
check("sentiment latest", (s["value"], s["as_of"]), (51.5, "2026-11-01"))
check("sentiment prior", s["prior"], 48.0)
check("sentiment MoM change", s["change"], 3.5)
check("history capped at 12", len(s["history"]), 11)
check("history is oldest-first", (s["history"][0]["value"], s["history"][-1]["value"]), (60.1, 51.5))
check("sentiment: up is good", s["good"], "up")

i = tiles["umich_infexp"]
check("inflation exp latest", i["value"], 3.7)
check("inflation exp change", i["change"], -1.0)
check("inflation exp: down is good", i["good"], "down")
check("no errors", [t["error"] for t in tiles.values()], [None, None])

print("\n=== a failing series reports, it does not vanish ===")
serve({"UMCSENT": UMCSENT}, status=200)   # MICH -> 404
tiles = {t["key"]: t for t in ns.fetch_monthly_macro()}
check("both tiles still returned", len(tiles), 2)
check("failed tile carries the error", tiles["umich_infexp"]["error"], "HTTP 404")
check("failed tile has no value", tiles["umich_infexp"]["value"], None)
check("healthy tile unaffected", tiles["umich_sentiment"]["value"], 51.5)

serve({"UMCSENT": "DATE,UMCSENT\n2026-11-01,.", "MICH": MICH})
tiles = {t["key"]: t for t in ns.fetch_monthly_macro()}
check("all-missing series -> error not a number", tiles["umich_sentiment"]["error"], "no usable rows")

def boom(url, timeout=20): raise RuntimeError("fred down")
ns._fred_get = boom
tiles = {t["key"]: t for t in ns.fetch_monthly_macro()}
check("exception -> error on every tile, no crash",
      [bool(t["error"]) for t in tiles.values()], [True, True])

print("\n=== single observation: no fake change ===")
serve({"UMCSENT": "DATE,UMCSENT\n2026-11-01,51.5", "MICH": MICH})
tiles = {t["key"]: t for t in ns.fetch_monthly_macro()}
check("value set", tiles["umich_sentiment"]["value"], 51.5)
check("no prior invented", tiles["umich_sentiment"]["prior"], None)
check("no change invented", tiles["umich_sentiment"]["change"], None)

print("\nALL PASS" if ok else "\nSOME CHECKS FAILED")
