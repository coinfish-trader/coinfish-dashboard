"""
Coinfish Newsfeed - data source fetchers.

All sources here are free / keyless public endpoints:
  - SEC EDGAR "Latest Filings" real-time feed (getcurrent)
  - SEC EDGAR full-text search (used to pull recent Form 4 insider buys/sells)
  - Yahoo Finance per-ticker RSS + top-stories RSS
  - CNBC top news RSS, MarketWatch top stories RSS, Federal Reserve press releases RSS
  - Trump's Truth Social posts via the trumpstruth.org archive RSS
  - Nasdaq public calendar JSON endpoints (dividends / IPOs / economic events)
  - ForexFactory weekly calendar XML (economic event importance ratings)
  - yfinance for watchlist price/% change (ticker tape)

None of these require an API key or account. Coverage is a step below true
paid wires (Benzinga's real API, PR Newswire structured feed, X/Twitter
monitoring) which the Stock Trader Network product pays
for - those are not included here. See README for what's in vs out.
"""

import re
import html
import time
import difflib
import xml.etree.ElementTree as ET
from datetime import datetime as _dt, timedelta as _timedelta
from zoneinfo import ZoneInfo
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import quote as _quote   # ^VIX -> %5EVIX in chart URLs

import requests
from requests.adapters import HTTPAdapter
import feedparser
import yfinance as yf

SEC_HEADERS = {
    # SEC requires a descriptive User-Agent identifying the requester.
    "User-Agent": "Coinfish Trading Company billy@coinfishtraders.com",
    "Accept-Encoding": "gzip, deflate",
}

NASDAQ_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json",
}

# Nasdaq's Akamai edge began refusing us outright on 2026-12-23: plain
# `requests` just hangs until the read timeout, which emptied the Economic
# Calendar, Earnings, Ex-Dividend and IPO panels and cost 10s per call doing
# it. Same shape as the FRED block (see _fred_get), but a notch stricter -
# curl_cffi impersonating CHROME times out exactly like requests does, while
# the Safari fingerprint gets a 200 in under a second. Verified across all
# four calendar endpoints and five consecutive calls.
#
# If this starts failing again, try another impersonate target before
# concluding the IP is blocked; on this project a dead source has three times
# turned out to be a handshake or a header, never the address.
NASDAQ_IMPERSONATE = "safari17_0"


def _nasdaq_get(url, timeout=12):
    try:
        from curl_cffi import requests as _cffi
        return _cffi.get(url, headers=NASDAQ_HEADERS, timeout=timeout,
                         impersonate=NASDAQ_IMPERSONATE)
    except ImportError:
        return _session.get(url, headers=NASDAQ_HEADERS, timeout=timeout)


YAHOO_HEADERS = {"User-Agent": "Mozilla/5.0"}

_session = requests.Session()
# gunicorn runs 2 gthread workers x 8 threads (see Procfile), and several
# fetchers fan out further with their own ThreadPoolExecutor, so the default
# pool of 10 per host would queue Yahoo calls against each other. Sized to
# match rather than silently serialise.
_session.mount("https://", HTTPAdapter(pool_connections=16, pool_maxsize=32))
_session.mount("http://", HTTPAdapter(pool_connections=4, pool_maxsize=8))


# ---------------------------------------------------------------------------
# SEC EDGAR - real-time filings feed
# ---------------------------------------------------------------------------

FORM_TYPES_DEFAULT = ["8-K", "4", "13D", "13G", "S-1", "424B", "6-K"]

def fetch_sec_current_filings(form_type="", count=100, timeout=12):
    """
    Pulls the SEC EDGAR 'Latest Filings' Atom feed.
    form_type="" returns all recent filings across all form types.
    """
    url = (
        "https://www.sec.gov/cgi-bin/browse-edgar"
        f"?action=getcurrent&type={form_type}&company=&dateb=&owner=include"
        f"&count={count}&output=atom"
    )
    try:
        resp = _session.get(url, headers=SEC_HEADERS, timeout=timeout)
        if resp.status_code != 200:
            return [], f"SEC EDGAR HTTP {resp.status_code}"

        root = ET.fromstring(resp.content)
        ns = {"a": "http://www.w3.org/2005/Atom"}
        out = []
        for entry in root.findall("a:entry", ns):
            title = (entry.findtext("a:title", default="", namespaces=ns) or "").strip()
            link_el = entry.find("a:link", ns)
            link = link_el.get("href") if link_el is not None else None
            updated = entry.findtext("a:updated", default="", namespaces=ns)

            # Title looks like "8-K - Jet.AI Inc. (0001861622) (Filer)"
            m = re.match(r"^([\w\-/]+)\s*-\s*(.+?)\s*\((\d{10})\)", title)
            form, company, cik = (m.group(1), m.group(2), m.group(3)) if m else (None, title, None)

            out.append({
                "form": form,
                "company": company,
                "cik": cik,
                "title": title,
                "link": link,
                "updated": updated,
                "source": "SEC EDGAR",
            })
        return out, None
    except Exception as exc:
        return [], f"SEC EDGAR: {exc}"


def fetch_sec_filings_multi(form_types=None, count_per_type=40):
    """Fetch several form types in parallel and merge, newest first."""
    form_types = form_types or FORM_TYPES_DEFAULT
    results = []
    errors = []

    def _one(ft):
        rows, err = fetch_sec_current_filings(form_type=ft, count=count_per_type)
        return rows, err

    with ThreadPoolExecutor(max_workers=len(form_types)) as ex:
        futures = {ex.submit(_one, ft): ft for ft in form_types}
        for fut in as_completed(futures):
            rows, err = fut.result()
            results.extend(rows)
            if err:
                errors.append(err)

    # de-dupe by link, sort by updated desc
    seen = set()
    deduped = []
    for r in results:
        key = r.get("link") or r.get("title")
        if key in seen:
            continue
        seen.add(key)
        deduped.append(r)

    deduped.sort(key=lambda r: r.get("updated") or "", reverse=True)
    return deduped, errors


# ---------------------------------------------------------------------------
# SEC EDGAR - full text search (used for insider Form 4 buy/sell headlines)
# ---------------------------------------------------------------------------

def fetch_sec_form4_recent(limit=25, timeout=12):
    """
    Recent Form 4 (insider transaction) filings via EDGAR full text search.
    Note: full text search indexes the filing, not the parsed transaction
    detail, so this returns filer/company + link, not dollar amounts.
    """
    url = "https://efts.sec.gov/LATEST/search-index?q=&forms=4"
    try:
        resp = _session.get(url, headers=SEC_HEADERS, timeout=timeout)
        if resp.status_code != 200:
            return [], f"SEC full-text search HTTP {resp.status_code}"
        data = resp.json()
        hits = data.get("hits", {}).get("hits", [])[:limit]
        out = []
        for h in hits:
            src = h.get("_source", {})
            names = src.get("display_names", [])
            out.append({
                "form": "4",
                "companies": names,
                "filed": src.get("file_date") or src.get("period_ending"),
                "id": h.get("_id"),
                "source": "SEC Form 4",
            })
        return out, None
    except Exception as exc:
        return [], f"SEC full-text search: {exc}"



# ---------------------------------------------------------------------------
# Article preview helpers (used by the Market Feed pop-up)
# ---------------------------------------------------------------------------

def _clean_text(raw, limit=600):
    """RSS description -> plain text preview, trimmed to `limit` chars."""
    if not raw:
        return ""
    text = html.unescape(re.sub(r"<[^>]+>", " ", raw))
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) > limit:
        text = text[:limit - 3].rstrip() + "..."
    return text


def _entry_image(e):
    """First usable image URL on a feed entry (media:content / thumbnail / enclosure), or None."""
    for key in ("media_content", "media_thumbnail"):
        for m in e.get(key) or []:
            url = m.get("url")
            if url and url.startswith("http"):
                return url
    for link in e.get("links") or []:
        if (link.get("type") or "").startswith("image/") and link.get("href"):
            return link["href"]
    return None


def _preview_fields(e):
    return {
        "summary": _clean_text(e.get("summary") or e.get("description")),
        "image": _entry_image(e),
    }

# ---------------------------------------------------------------------------
# Yahoo Finance RSS - per-ticker + general market
# ---------------------------------------------------------------------------

def fetch_yahoo_ticker_news(ticker, timeout=10):
    url = f"https://feeds.finance.yahoo.com/rss/2.0/headline?s={ticker}&region=US&lang=en-US"
    try:
        resp = _session.get(url, headers=YAHOO_HEADERS, timeout=timeout)
        if resp.status_code != 200:
            return [], f"Yahoo RSS HTTP {resp.status_code}"
        feed = feedparser.parse(resp.content)
        out = []
        for e in feed.entries:
            out.append({
                "ticker": ticker,
                "headline": e.get("title"),
                "link": e.get("link"),
                "published": e.get("published"),
                "source": "Yahoo Finance","source": "Yahoo Finance",
                **_preview_fields(e),
            })
        return out, None
    except Exception as exc:
        return [], f"Yahoo RSS ({ticker}): {exc}"


def fetch_yahoo_top_stories(timeout=10):
    url = "https://finance.yahoo.com/rss/topstories"
    try:
        resp = _session.get(url, headers=YAHOO_HEADERS, timeout=timeout)
        if resp.status_code != 200:
            return [], f"Yahoo top stories HTTP {resp.status_code}"
        feed = feedparser.parse(resp.content)
        out = []
        for e in feed.entries:
            out.append({
                "ticker": None,
                "headline": e.get("title"),
                "link": e.get("link"),
                "published": e.get("published"),
                "source": "Yahoo Finance","source": "Yahoo Finance",
                **_preview_fields(e),
            })
        return out, None
    except Exception as exc:
        return [], f"Yahoo top stories: {exc}"


def fetch_yahoo_news_multi(tickers, max_workers=10):
    """Fetch per-ticker Yahoo news across the watchlist in parallel."""
    all_items = []
    errors = []

    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        futures = {ex.submit(fetch_yahoo_ticker_news, t): t for t in tickers}
        for fut in as_completed(futures):
            items, err = fut.result()
            all_items.extend(items)
            if err:
                errors.append(err)

    top, top_err = fetch_yahoo_top_stories()
    all_items.extend(top)
    if top_err:
        errors.append(top_err)

    # de-dupe by link
    seen = set()
    deduped = []
    for it in all_items:
        key = it.get("link")
        if key in seen:
            continue
        seen.add(key)
        deduped.append(it)

    def _sort_key(it):
        try:
            return time.mktime(time.strptime(it["published"][:25], "%a, %d %b %Y %H:%M:%S"))
        except Exception:
            return 0

    deduped.sort(key=_sort_key, reverse=True)
    return deduped, errors


# ---------------------------------------------------------------------------
# Additional free RSS sources: CNBC, MarketWatch, Federal Reserve
# ---------------------------------------------------------------------------

def _html_to_paragraphs(raw, limit_words=5000):
    """Feed-embedded article HTML (content:encoded) -> plain text, one paragraph per line."""
    if not raw:
        return ""
    t = re.sub(r"(?i)<\s*(br|/p|/div|/h[1-6]|/li|/blockquote)\s*/?>", "\n", raw)
    t = html.unescape(re.sub(r"<[^>]+>", " ", t))
    paras = [re.sub(r"[ \t\r\f\v]+", " ", x).strip() for x in t.split("\n")]
    paras = [x for x in paras if x]
    words = 0
    out = []
    for para in paras:
        out.append(para)
        words += len(para.split())
        if words >= limit_words:
            break
    return "\n".join(out)


def _fetch_generic_rss_multi(urls, source_label, timeout=10):
    """Several feeds from one outlet under one source label."""
    all_items, errors, seen = [], [], set()
    for url in urls:
        items, err = _fetch_generic_rss(url, source_label, timeout=timeout)
        for it in items:
            if it["link"] in seen:
                continue
            seen.add(it["link"])
            all_items.append(it)
        if err:
            errors.append(err)
    return all_items, ("; ".join(errors) if errors else None)


def _fetch_generic_rss(url, source_label, timeout=10):
    try:
        resp = _session.get(url, headers=YAHOO_HEADERS, timeout=timeout)
        if resp.status_code != 200:
            return [], f"{source_label} HTTP {resp.status_code}"
        feed = feedparser.parse(resp.content)
        out = []
        for e in feed.entries:
            out.append({
                "ticker": None,
                "headline": e.get("title"),
                "link": e.get("link"),
                "published": e.get("published"),
                "source": source_label,
                **_preview_fields(e),
            })
            content = (e.get("content") or [{}])[0].get("value") if e.get("content") else None
            if content:
                full = _html_to_paragraphs(content)
                if len(full.split()) >= 80:
                    out[-1]["content"] = full
        return out, None
    except Exception as exc:
        return [], f"{source_label}: {exc}"


def fetch_cnbc_top_news(timeout=10):
    # CNBC's public "Top News" RSS (partnerId wrss01, id 100003114).
    url = "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=100003114"
    return _fetch_generic_rss(url, "CNBC", timeout=timeout)


def fetch_marketwatch_top_stories(timeout=10):
    url = "https://feeds.content.dowjones.io/public/rss/mw_topstories"
    return _fetch_generic_rss(url, "MarketWatch", timeout=timeout)


def fetch_fed_press_releases(timeout=10):
    # Federal Reserve Board press releases - low volume, high relevance for
    # rate/macro-driven SPY/QQQ moves.
    url = "https://www.federalreserve.gov/feeds/press_all.xml"
    return _fetch_generic_rss(url, "Federal Reserve", timeout=timeout)


def fetch_bloomberg_markets(timeout=10):
    # Bloomberg's public Markets RSS feed - free, keyless, headlines + link
    # (article body is Bloomberg's usual paywall, same as clicking through
    # from any other aggregator).
    url = "https://feeds.bloomberg.com/markets/news.rss"
    return _fetch_generic_rss(url, "Bloomberg", timeout=timeout)


def fetch_fox_business(timeout=10):
    # Fox Business's "Latest" + "Markets" feeds, both free/keyless. Combined
    # under one source label (same pattern as Yahoo's per-ticker + top
    # stories both being labeled "Yahoo Finance").
    all_items = []
    errors = []
    for url in (
        "https://feeds.foxbusiness.com/foxbusiness/latest",
        "https://feeds.foxbusiness.com/foxbusiness/markets",
    ):
        items, err = _fetch_generic_rss(url, "Fox Business", timeout=timeout)
        all_items.extend(items)
        if err:
            errors.append(err)
    # Keep the (items, error) shape consistent with the other single-feed
    # fetchers below (a single string or None), not a list.
    return all_items, ("; ".join(errors) if errors else None)


def fetch_barchart_options_news(timeout=10):
    # Barchart's Options News RSS - specifically options market activity,
    # the most on-thesis free feed for a credit-spread/iron-condor shop.
    url = "https://www.barchart.com/news/rss/financials/options-news"
    return _fetch_generic_rss(url, "Barchart", timeout=timeout)


def fetch_wsj_markets(timeout=10):
    # WSJ's Markets RSS, served fresh via the dowjones.io content API.
    # NOTE: the older feeds.a.dj.com/rss/RSSMarketsMain.xml URL (widely
    # referenced in old guides) returns HTTP 200 but is frozen/dead - every
    # item on it is dated Jan 2025 no matter when you fetch it. Confirmed
    # this feeds.content.dowjones.io endpoint is the live one before wiring
    # it in (checked item pubDates match today, not a stale cached copy).
    url = "https://feeds.content.dowjones.io/public/rss/RSSMarketsMain"
    return _fetch_generic_rss(url, "WSJ", timeout=timeout)


# ---------------------------------------------------------------------------
# Additional major outlets (added 2026-09-16). All free/keyless RSS, each
# checked live for same-day items before wiring in.
#   Paywalled (headline + summary + link only in the pop-up): NYT, FT.
#   Server-blocked article pages (summary + link only): Seeking Alpha,
#   Investing.com.
#   Full article text available: Nasdaq, Zero Hedge, BBC, Business Insider,
#   Axios (the last two embed the full article in the feed itself).
# Business Insider and Axios only publish general feeds (no markets-only
# feed exists), so expect some non-market stories from those two.
# ---------------------------------------------------------------------------

def fetch_nyt_business(timeout=10):
    return _fetch_generic_rss_multi([
        "https://rss.nytimes.com/services/xml/rss/nyt/Business.xml",
        "https://rss.nytimes.com/services/xml/rss/nyt/Economy.xml",
    ], "NYT", timeout=timeout)


def fetch_ft_markets(timeout=10):
    return _fetch_generic_rss("https://www.ft.com/markets?format=rss", "Financial Times", timeout=timeout)


def fetch_seeking_alpha(timeout=10):
    # "Market Currents" = SA's fast breaking-news wire (not the opinion articles).
    return _fetch_generic_rss("https://seekingalpha.com/market_currents.xml", "Seeking Alpha", timeout=timeout)


def fetch_investing_com(timeout=10):
    # news_25 = Stock Market News, news_14 = Economy News.
    return _fetch_generic_rss_multi([
        "https://www.investing.com/rss/news_25.rss",
        "https://www.investing.com/rss/news_14.rss",
    ], "Investing.com", timeout=timeout)


def fetch_nasdaq_news(timeout=10):
    return _fetch_generic_rss_multi([
        "https://www.nasdaq.com/feed/rssoutbound?category=Markets",
        "https://www.nasdaq.com/feed/rssoutbound?category=Stocks",
    ], "Nasdaq", timeout=timeout)


def fetch_zerohedge(timeout=10):
    return _fetch_generic_rss("https://feeds.feedburner.com/zerohedge/feed", "Zero Hedge", timeout=timeout)


def fetch_bbc_business(timeout=10):
    return _fetch_generic_rss("https://feeds.bbci.co.uk/news/business/rss.xml", "BBC", timeout=timeout)


def fetch_business_insider(timeout=10):
    return _fetch_generic_rss("https://feeds.businessinsider.com/custom/all", "Business Insider", timeout=timeout)


def fetch_axios(timeout=10):
    return _fetch_generic_rss("https://api.axios.com/feed/", "Axios", timeout=timeout)


# ---------------------------------------------------------------------------
# Full-article extraction for the Market Feed pop-up
# ---------------------------------------------------------------------------
# Paywalled outlets are never fetched (no paywall workarounds): the pop-up
# shows their summary + link. Everything else is attempted; if the site
# blocks the request or the extracted text is too thin, the pop-up falls
# back to the summary.
PAYWALLED_SOURCES = {"WSJ", "MarketWatch", "Bloomberg", "NYT", "Financial Times", "Barchart"}
# Sources whose pages consistently refuse server requests - skip the attempt.
BLOCKED_SOURCES = {"CNBC", "Investing.com", "Seeking Alpha"}
# Full text already in hand (feed item carries it, or it's the post itself).
INLINE_FULL_SOURCES = {"Trump's Truths"}

ARTICLE_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0 Safari/537.36",
    "Accept-Language": "en-US,en;q=0.9",
}


def full_text_possible(item):
    src = item.get("source")
    if item.get("content") or src in INLINE_FULL_SOURCES:
        return True
    return src not in PAYWALLED_SOURCES and src not in BLOCKED_SOURCES


def fetch_article_text(url, timeout=12, max_words=5000):
    """Download an article page and extract the readable body text.
    Returns (text, error). Text is one paragraph per line."""
    import trafilatura  # imported lazily so the rest of the app doesn't depend on it
    try:
        resp = _session.get(url, headers=ARTICLE_HEADERS, timeout=timeout, allow_redirects=True)
        if resp.status_code != 200:
            return "", f"HTTP {resp.status_code}"
        text = trafilatura.extract(
            resp.text, url=resp.url, favor_precision=True,
            include_comments=False, include_tables=False,
        ) or ""
    except Exception as exc:
        return "", str(exc)
    paras = [p.strip() for p in text.split("\n") if p.strip()]
    out, words = [], 0
    for para in paras:
        out.append(para)
        words += len(para.split())
        if words >= max_words:
            break
    text = "\n".join(out)
    if len(text.split()) < 60:
        return "", "too little text extracted"
    return text, None


def fetch_trump_truths(timeout=10, limit=40):
    # Donald Trump's Truth Social posts ("Trump's Truths"), via the public
    # trumpstruth.org archive RSS. Truth Social's own API
    # (truthsocial.com/api/v1/...) sits behind Cloudflare and returns 403 to
    # scripts, so the archive is the reliable keyless route. It updates
    # within minutes of a post.
    #
    # Many archive items are titled "[No Title] - Post from ...", so the post
    # text (description) is used as the headline (trimmed to 160 chars for
    # the list; the full post goes in `summary` for the pop-up). Empty posts (image/video
    # only) and bare "RT: <url>" reposts are skipped as zero-signal.
    # Link points at the original truthsocial.com post when available.
    url = "https://www.trumpstruth.org/feed"
    label = "Trump's Truths"
    try:
        resp = _session.get(url, headers=YAHOO_HEADERS, timeout=timeout)
        if resp.status_code != 200:
            return [], f"{label} HTTP {resp.status_code}"
        feed = feedparser.parse(resp.content)
        out = []
        for e in feed.entries:
            raw = e.get("summary") or e.get("description") or ""
            text = html.unescape(re.sub(r"<[^>]+>", " ", raw))
            text = re.sub(r"\s+", " ", text).strip()
            if not text:
                title = (e.get("title") or "").strip()
                if title and not title.startswith("[No Title]"):
                    text = title
            if not text or re.fullmatch(r"RT:\s*\S+", text):
                continue
            headline = text if len(text) <= 160 else text[:157].rstrip() + "..."
            out.append({
                "ticker": None,
                "headline": headline,
                "summary": _clean_text(text, limit=3000),
                "image": _entry_image(e),
                "link": e.get("truth_originalurl") or e.get("link"),
                "published": e.get("published"),
                "source": label,
            })
            if len(out) >= limit:
                break
        return out, None
    except Exception as exc:
        return [], f"{label}: {exc}"


def _published_ts(it):
    """Epoch seconds for an item's published string (RFC 2822 or ISO 8601), tz-aware."""
    from email.utils import parsedate_to_datetime
    raw = (it.get("published") or "").strip()
    if not raw:
        return 0
    try:
        return parsedate_to_datetime(raw).timestamp()
    except Exception:
        pass
    try:
        return _dt.fromisoformat(raw.replace("Z", "+00:00")).timestamp()
    except Exception:
        return 0


def fetch_all_news_multi(tickers, max_workers=10):
    """
    Combines per-ticker Yahoo news, Yahoo top stories, CNBC, MarketWatch,
    Fed press releases, Bloomberg, Fox Business, Barchart Options News,
    WSJ Markets, Trump's Truth Social posts, NYT, FT, Seeking Alpha,
    Investing.com, Nasdaq, Zero Hedge, BBC, Business Insider and Axios into
    one deduped, time-sorted list.
    """
    all_items = []
    errors = []

    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        futures = {ex.submit(fetch_yahoo_ticker_news, t): t for t in tickers}
        for fut in as_completed(futures):
            items, err = fut.result()
            all_items.extend(items)
            if err:
                errors.append(err)

    outlet_fetchers = (
        fetch_yahoo_top_stories,
        fetch_cnbc_top_news,
        fetch_marketwatch_top_stories,
        fetch_fed_press_releases,
        fetch_bloomberg_markets,
        fetch_fox_business,
        fetch_barchart_options_news,
        fetch_wsj_markets,
        fetch_trump_truths,
        fetch_nyt_business,
        fetch_ft_markets,
        fetch_seeking_alpha,
        fetch_investing_com,
        fetch_nasdaq_news,
        fetch_zerohedge,
        fetch_bbc_business,
        fetch_business_insider,
        fetch_axios,
    )
    # Outlet feeds run in parallel (18 feeds sequentially could stack up
    # several 10s timeouts on a bad day).
    with ThreadPoolExecutor(max_workers=8) as ex:
        for items, err in ex.map(lambda f: f(), outlet_fetchers):
            all_items.extend(items)
            if err:
                errors.append(err)

    seen = set()
    deduped = []
    for it in all_items:
        key = it.get("link")
        if key in seen:
            continue
        seen.add(key)
        deduped.append(it)

    deduped.sort(key=_published_ts, reverse=True)
    return deduped, errors


# ---------------------------------------------------------------------------
# Nasdaq public calendars (dividends / IPO / economic events)
# ---------------------------------------------------------------------------

def fetch_nasdaq_dividends(date_str, timeout=10):
    url = f"https://api.nasdaq.com/api/calendar/dividends?date={date_str}"
    try:
        resp = _nasdaq_get(url, timeout=timeout)
        if resp.status_code != 200:
            return [], f"Nasdaq dividends HTTP {resp.status_code}"
        data = resp.json()
        rows = (data.get("data") or {}).get("calendar", {}).get("rows") or []
        return rows, None
    except Exception as exc:
        return [], f"Nasdaq dividends: {exc}"


def fetch_nasdaq_ipo_calendar(month_str, timeout=10):
    url = f"https://api.nasdaq.com/api/ipo/calendar?date={month_str}"
    try:
        resp = _nasdaq_get(url, timeout=timeout)
        if resp.status_code != 200:
            return {}, f"Nasdaq IPO calendar HTTP {resp.status_code}"
        data = resp.json().get("data") or {}
        return data, None
    except Exception as exc:
        return {}, f"Nasdaq IPO calendar: {exc}"


def fetch_nasdaq_economic_events(date_str, timeout=10):
    # QUIRK (confirmed 2026-07-09): this endpoint's date bucketing runs a
    # full day ahead of reality. Requesting date=<real today> returns
    # events that actually belong to <real today minus 1 day>, and today's
    # real events sit under date=<real today plus 1 day> instead. Verified
    # three independent ways: (1) Initial Jobless Claims - a release that
    # ONLY ever happens on Thursdays - was absent from the date=<Thursday>
    # response and present under date=<Friday>; (2) FOMC Meeting Minutes
    # (confirmed via web search to have released Wed 2026-07-08 2pm ET) only
    # showed up under date=<Thursday>, one day late; (3) Existing Home Sales
    # (confirmed via web search to release Thu 2026-07-09 10am ET) only
    # showed up under date=<Friday>, one day late. Each row itself has no
    # date field (just a "gmt" time-of-day), so the date is purely which
    # bucket the caller requests - meaning this is safe to compensate for
    # by requesting tomorrow's date to get today's real events, without
    # touching anything inside each row. Whether this is Nasdaq's own bug
    # or an intentional-but-undocumented convention on their end is unknown;
    # this is their informal public endpoint, not an official/versioned API.
    # The caller (app.py's /api/calendar) does the +1 day compensation.
    # Not verified whether Nasdaq's dividends/IPO calendar endpoints share
    # this quirk - untouched pending a specific report of them being wrong.
    url = f"https://api.nasdaq.com/api/calendar/economicevents?date={date_str}"
    try:
        resp = _nasdaq_get(url, timeout=timeout)
        if resp.status_code != 200:
            return [], f"Nasdaq economic events HTTP {resp.status_code}"
        data = resp.json()
        rows = (data.get("data") or {}).get("rows") or []
        return rows, None
    except Exception as exc:
        return [], f"Nasdaq economic events: {exc}"


# ---------------------------------------------------------------------------
# Economic event importance (High/Medium/Low) via ForexFactory's free
# weekly calendar feed, cross-referenced onto the Nasdaq event rows above
# (Nasdaq gives real actual/consensus/previous figures but no importance
# rating; ForexFactory's feed has the rating but no post-release actuals).
# ---------------------------------------------------------------------------

FF_COUNTRY_TO_NASDAQ = {
    "USD": ["United States"],
    "GBP": ["United Kingdom"],
    "JPY": ["Japan"],
    "EUR": ["Eurozone", "Germany", "France", "Italy", "Spain", "Netherlands"],
    "CAD": ["Canada"],
    "AUD": ["Australia"],
    "NZD": ["New Zealand"],
    "CHF": ["Switzerland"],
    "CNY": ["China"],
}
# Reverse map: Nasdaq country name -> set of FF currency codes that could match it.
_NASDAQ_TO_FF_CCY = {}
for _ccy, _countries in FF_COUNTRY_TO_NASDAQ.items():
    for _c in _countries:
        _NASDAQ_TO_FF_CCY.setdefault(_c, set()).add(_ccy)

HIGH_IMPORTANCE_KEYWORDS = [
    "cpi", "consumer price index", "ppi", "producer price index",
    "nonfarm payroll", "non-farm payroll", "payrolls", "gdp",
    "fomc", "interest rate decision", "rate decision", "fed funds",
    "unemployment rate", "core pce", "pce price index", "retail sales",
    "employment change",
]
MEDIUM_IMPORTANCE_KEYWORDS = [
    "pmi", "consumer confidence", "durable goods", "housing starts",
    "industrial production", "trade balance", "building permits",
    "existing home sales", "new home sales", "ism", "consumer sentiment",
    "jobless claims", "unemployment claims", "factory orders",
]


def _normalize_title(s):
    s = (s or "").lower()
    s = re.sub(r"\(.*?\)", " ", s)          # drop parenthetical qualifiers
    s = re.sub(r"[^a-z0-9 ]", " ", s)       # drop punctuation like m/m, q/q
    s = re.sub(r"\s+", " ", s).strip()
    return s


def _keyword_importance(title):
    norm = _normalize_title(title)

    # Routine Fed/BoE/etc speaker events and nowcast models get swept up by
    # broad keywords (e.g. "FOMC Member Bowman Speaks" contains "fomc";
    # "Atlanta Fed GDPNow" contains "gdp") but aren't real market-moving
    # releases the way an actual rate decision or GDP print is. Cap those.
    if "speaks" in norm or "speech" in norm or "testimony" in norm:
        return "Medium"
    if "gdpnow" in norm or "nowcast" in norm:
        return "Medium"

    if any(k in norm for k in HIGH_IMPORTANCE_KEYWORDS):
        return "High"
    if any(k in norm for k in MEDIUM_IMPORTANCE_KEYWORDS):
        return "Medium"
    return "Low"


_ff_cache = {"data": None, "err": None, "ts": 0.0}
FF_CACHE_TTL = 300  # 5 min - protects against the feed's rate limiting (HTTP 429)
                    # when multiple callers (today's importance + week view)
                    # need it within the same request cycle.


def fetch_ff_calendar(timeout=10):
    """
    ForexFactory's (FairEconomy-hosted) weekly economic calendar XML.
    Free, keyless. Returns events with an editorial impact rating but no
    post-release actual values. Cached briefly since this feed 429s under
    even light repeat traffic.
    """
    now = time.time()
    if _ff_cache["data"] is not None and (now - _ff_cache["ts"]) < FF_CACHE_TTL:
        return _ff_cache["data"], _ff_cache["err"]

    url = "https://nfs.faireconomy.media/ff_calendar_thisweek.xml"
    try:
        resp = _session.get(url, headers=YAHOO_HEADERS, timeout=timeout)
        if resp.status_code != 200:
            err = f"ForexFactory calendar HTTP {resp.status_code}"
            # Serve stale data on a rate limit / transient failure rather than
            # returning empty if we have anything cached at all.
            if _ff_cache["data"] is not None:
                return _ff_cache["data"], err
            return [], err
        root = ET.fromstring(resp.content)
        out = []
        for e in root.findall("event"):
            out.append({
                "title": e.findtext("title"),
                "country": e.findtext("country"),
                "date": e.findtext("date"),   # MM-DD-YYYY
                "time": e.findtext("time"),
                "impact": e.findtext("impact"),
                "forecast": e.findtext("forecast"),
                "previous": e.findtext("previous"),
                "url": e.findtext("url"),
            })
        _ff_cache["data"] = out
        _ff_cache["err"] = None
        _ff_cache["ts"] = now
        return out, None
    except Exception as exc:
        err = f"ForexFactory calendar: {exc}"
        if _ff_cache["data"] is not None:
            return _ff_cache["data"], err
        return [], err


def _parse_econ_number(v):
    """Best-effort numeric parse of a Nasdaq stat field ("0.3%", "&nbsp;",
    "336.12", "-0.1%") - returns None for blanks/unparseable values."""
    if v is None:
        return None
    s = str(v).replace("&nbsp;", "").replace("%", "").replace(",", "").strip()
    if not s:
        return None
    try:
        return float(s)
    except ValueError:
        return None


_BARE_INFLATION_TITLES = ("CPI", "Core CPI", "PPI", "Core PPI")


def tag_cpi_period(row):
    """
    Nasdaq's feed returns bare "CPI"/"Core CPI"/"PPI"/"Core PPI" rows twice
    a month with no month-over-month vs year-over-year label - one row is
    the MoM print (small, typically 0-1%), the other is the YoY print
    (typically 1-9%). Billy asked to distinguish them at a glance (CPI
    first, then asked for the same treatment on PPI), so this appends
    "(MoM)" or "(YoY)" to the event name based on the magnitude of
    whichever figure is available (consensus, then previous, then actual -
    whichever's populated first). Only touches these bare titles;
    index-level variants ("Core CPI Index", "CPI Index, n.s.a.", etc.)
    already carry their own distinct names and are left untouched.
    Threshold of 1.5% is comfortably between typical MoM (rarely above ~1%)
    and YoY (rarely below ~2%) prints for both CPI and PPI.
    """
    name = (row.get("eventName") or "").strip()
    if name not in _BARE_INFLATION_TITLES:
        return
    for key in ("consensus", "previous", "actual"):
        val = _parse_econ_number(row.get(key))
        if val is not None:
            row["eventName"] = f"{name} ({'YoY' if abs(val) >= 1.5 else 'MoM'})"
            return
    # No usable figure on any field to infer from - leave the bare name as is.


def annotate_economic_importance(rows, date_str):
    """
    Takes Nasdaq economic-event rows (for date_str, format YYYY-MM-DD) and
    adds an "importance" field (High/Medium/Low) to each, sourced from the
    ForexFactory calendar where a confident title+country+date match is
    found, falling back to a keyword heuristic otherwise.
    """
    ff_events, ff_err = fetch_ff_calendar()

    target_date = None
    try:
        d = _dt.strptime(date_str, "%Y-%m-%d")
        target_date = d.strftime("%m-%d-%Y")
    except Exception:
        pass

    ff_today = [e for e in ff_events if e.get("date") == target_date] if target_date else []

    for row in rows:
        tag_cpi_period(row)
        matched_impact = None
        nasdaq_country = row.get("country")
        allowed_ccys = _NASDAQ_TO_FF_CCY.get(nasdaq_country)
        norm_title = _normalize_title(row.get("eventName"))

        best_ratio = 0.0
        best_impact = None
        for ff_ev in ff_today:
            if allowed_ccys and ff_ev.get("country") not in allowed_ccys:
                continue
            ratio = difflib.SequenceMatcher(None, norm_title, _normalize_title(ff_ev.get("title"))).ratio()
            if ratio > best_ratio:
                best_ratio = ratio
                best_impact = ff_ev.get("impact")

        if best_ratio >= 0.6 and best_impact in ("High", "Medium", "Low"):
            matched_impact = best_impact
            row["importance_source"] = "forexfactory"
        else:
            matched_impact = _keyword_importance(row.get("eventName"))
            row["importance_source"] = "heuristic"

        row["importance"] = matched_impact

        edu = build_econ_education(row.get("eventName"), row.get("description"))
        row["edu_what"] = edu["what"]
        row["edu_trade"] = edu["trade"]

    return rows, ff_err


# ---------------------------------------------------------------------------
# Economic event education content ("what it measures" / "how it may affect
# trading"), shown in a click popup on each calendar row. Category-based so
# it covers any event title (including one-off international prints) without
# hand-curating every possible name. Reuses the same normalize/keyword-match
# approach as the importance classifier above.
# ---------------------------------------------------------------------------

ECON_CATEGORY_KEYWORDS = [
    ("fed", ["fomc", "interest rate decision", "rate decision", "rate statement",
              "press conference", "fed funds", "meeting minutes", "speaks",
              "speech", "testimony", "monetary policy"]),
    ("inflation", ["cpi", "consumer price index", "ppi", "producer price index",
                    "pce price index", "core pce", "inflation"]),
    ("employment", ["nonfarm payroll", "non-farm payroll", "payrolls",
                      "employment change", "unemployment rate", "jobless claims",
                      "unemployment claims", "adp employment", "employment"]),
    ("growth", ["gdp", "gross domestic product"]),
    ("sentiment", ["pmi", "consumer confidence", "consumer sentiment", "ism",
                     "economic optimism", "business confidence"]),
    ("housing", ["housing starts", "building permits", "existing home sales",
                  "new home sales", "house price", "home sales", "housing"]),
    ("manufacturing", ["durable goods", "industrial production", "factory orders",
                         "capacity utilization", "manufacturing"]),
    ("trade", ["trade balance", "current account"]),
    ("retail", ["retail sales"]),
    ("credit", ["consumer credit"]),
]

ECON_CATEGORY_WHAT = {
    "fed": "A Federal Reserve (or foreign central bank) event: a rate decision, policy statement, meeting minutes, or public remarks on monetary policy.",
    "inflation": "Measures the pace of price changes across the economy, at the consumer or producer level. Central to the Fed's rate decisions.",
    "employment": "Measures job creation, wages, or unemployment. A key input into the Fed's dual mandate and a read on overall economic health.",
    "growth": "Measures the total value of goods and services produced by the economy over the period.",
    "sentiment": "A survey-based gauge of how businesses or consumers feel about current and future economic conditions.",
    "housing": "Measures activity in the housing market: home sales, construction, or home prices.",
    "manufacturing": "Measures factory-sector output, orders, or business investment.",
    "trade": "Measures the gap between a country's exports and imports.",
    "retail": "Measures consumer spending at the retail level.",
    "credit": "Measures the change in outstanding consumer credit, loans and credit cards.",
    "default": "A scheduled economic data release tracked by traders for its potential to move markets.",
}

ECON_CATEGORY_TRADE = {
    "fed": "Anything tied to the Fed can move markets on tone alone, not just the headline number. Rate decision days especially carry the risk of a late-day reversal as the press conference gets parsed. Running an iron condor through an FOMC day usually calls for wider strikes than normal, or waiting until after the decision to enter.",
    "inflation": "Inflation prints are some of the market's biggest volatility triggers. A surprise vs. forecast can move SPY/QQQ sharply within minutes. If you're short premium (credit spreads, iron condors) into a High-impact inflation release, expect the possibility of a fast move through one side of your position. Many traders avoid opening new short-premium trades in the hour before this print and instead look to sell into the IV crush right after it lands.",
    "employment": "Jobs data drives Fed rate expectations, which ripples through stocks and the VIX alike. A big beat or miss can trigger a sharp intraday move and a volatility spike. Same playbook as inflation prints: be cautious holding tight short-premium positions into a High-impact jobs release, and watch for an IV crush opportunity once the number is digested.",
    "growth": "GDP moves markets less violently than inflation or jobs data, since it's often partly priced in already from earlier indicators, but a big surprise can still shift rate-cut expectations and jolt SPY/QQQ. Worth checking your open positions' width against the day's historical move if this print is flagged High.",
    "sentiment": "Survey data is a read on mood rather than hard numbers, so the market reaction is usually more contained than inflation or jobs releases. Still worth a glance before entering a same-day trade, since a big surprise (especially the ISM prints) can nudge the tape.",
    "housing": "Housing data moves rate-sensitive sectors and can shift Fed expectations at the margin, but rarely causes a broad SPY/QQQ shock on its own. Low to Medium priority for position sizing.",
    "manufacturing": "A read on business investment, usually a secondary market mover unless it diverges sharply from expectations. Fine to trade around normally.",
    "trade": "A slower-moving, lower-volatility release. Rarely a reason to adjust position sizing.",
    "retail": "A read on the health of the consumer, one of the more closely watched mid-tier releases. Can move markets meaningfully on a sharp surprise, worth some caution on a High-flagged print.",
    "credit": "A slower-moving, lower-priority release. Rarely worth adjusting a trading plan around.",
    "default": "Check the importance flag on this event. High-impact prints can trigger a short burst of realized volatility right around the release, worth factoring into position size and strike width if you're holding short premium through it. Medium and Low-impact releases are usually background noise for SPY/QQQ/IWM options trading.",
}


def _econ_category(title):
    norm = _normalize_title(title)
    for category, keywords in ECON_CATEGORY_KEYWORDS:
        if any(k in norm for k in keywords):
            return category
    return "default"


def clean_econ_description(desc):
    """Nasdaq's native event description: strip HTML remnants/entities and
    collapse whitespace so it reads as clean prose in the popup."""
    if not desc:
        return None
    text = html.unescape(desc)
    text = re.sub(r"<[^>]+>", " ", text)          # stray tags like <BR/>
    text = re.sub(r"[\r\n]+", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    if not text:
        return None
    if len(text) > 550:
        text = text[:547].rsplit(" ", 1)[0] + "..."
    return text


def build_econ_education(title, native_description=None):
    """Returns {"what": ..., "trade": ...} for the calendar click popup.
    Prefers Nasdaq's real description (Today view) when available, falls
    back to a category-based generic explanation (Week view / no description).
    The trading-impact note is always category-based."""
    category = _econ_category(title)
    cleaned = clean_econ_description(native_description)
    what = cleaned or ECON_CATEGORY_WHAT.get(category, ECON_CATEGORY_WHAT["default"])
    trade = ECON_CATEGORY_TRADE.get(category, ECON_CATEGORY_TRADE["default"])
    return {"what": what, "trade": trade, "category": category}


# ---------------------------------------------------------------------------
# Ticker tape (price + % change) via yfinance, for the Coinfish watchlist
# ---------------------------------------------------------------------------

def fetch_ticker_tape(tickers, max_workers=12):
    """
    NOTE: this used to read straight off fast_info.last_price /
    regular_market_previous_close. Found broken 2026-07-13 in the same
    debugging pass as Movers: fast_info.last_price freezes outside regular
    hours, AND its previous-close fields can be stale by MULTIPLE sessions
    (NVDA showed a previous_close two trading days old on a Monday
    premarket) - both bugs compounding to make the top ticker tape show
    numbers that didn't match reality. Switched to the same
    prepost-history + daily-history combo used by fetch_premarket_movers
    (see those functions' docstrings below for the full story).
    """
    results = []

    def _one(t):
        try:
            price, session, perr = _yf_prepost_price_retry(t)
            if session == "closed":
                # Overnight dead zone / weekend - no live tick exists at
                # all, fall back to today's close vs yesterday's.
                price, prev, cerr = _yf_daily_close_pair_retry(t)
            else:
                prev = None
                cerr = None
                if price is not None:
                    prev, cerr = _yf_prev_close_retry(t)
            if price is None or prev is None or prev == 0:
                return {"ticker": t, "price": None, "pct_change": None, "error": perr or cerr or "no price"}
            pct = round((price - prev) / prev * 100, 2)
            return {"ticker": t, "price": round(float(price), 2), "pct_change": pct, "error": None}
        except Exception as exc:
            return {"ticker": t, "price": None, "pct_change": None, "error": str(exc)}

    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        for r in ex.map(_one, tickers):
            results.append(r)

    order = {t: i for i, t in enumerate(tickers)}
    results.sort(key=lambda r: order.get(r["ticker"], 999))
    return results


# ---------------------------------------------------------------------------
# Pre-market movers - biggest % movers on the watchlist ahead of the open.
# yfinance's lightweight fast_info (used by fetch_ticker_tape above) doesn't
# carry premarket fields, so this uses the fuller .info call instead - still
# fast threaded (~2s for the full 58-name watchlist, tested). Falls back to
# the regular-session % change when premarket data isn't available (market
# already open, or a name with thin premarket volume Yahoo doesn't quote),
# so the widget still shows something meaningful outside premarket hours.
# ---------------------------------------------------------------------------

def _yf_fast_info_retry(ticker, retries=3, base_delay=0.6):
    """
    yf.Ticker(t).fast_info wrapped with retry+backoff - NOT the full .info.

    History: Movers/Market Cap/Heatmap originally used the full .info call
    and came back 100% "Expecting value: line 1 column 1 (char 0)" (a
    JSON-decode error, meaning Yahoo returned an empty body) once this app
    was deployed on Railway, even with retries and low concurrency. Root
    cause turned out to be the endpoint, not the pacing: .info needs
    Yahoo's quoteSummary API behind a cookie+crumb auth handshake, and that
    handshake is what's actually blocked from Railway's cloud IP - so every
    retry failed identically no matter how it was paced. fast_info uses the
    plain chart API instead (no crumb needed), which is the exact same
    thing fetch_ticker_tape/fetch_vix_snapshot/fetch_treasury_yields already
    use and which works fine live on Railway. Switching these three
    fetchers to fast_info fixed it. Tradeoff: fast_info has no company
    name/industry/premarket fields, so those are degraded (see call sites).
    Kept the retry+backoff wrapper anyway for ordinary transient hiccups.
    """
    last_exc = None
    for attempt in range(retries):
        try:
            info = yf.Ticker(ticker).fast_info
            if info and getattr(info, "last_price", None) is not None:
                return info, None
            last_exc = "empty/incomplete response"
        except Exception as exc:
            last_exc = str(exc)
        time.sleep(base_delay * (attempt + 1))
    return None, last_exc


# US market session boundaries (Eastern time, which is what yfinance's
# history() index comes back tz-localized to for US tickers).
_MARKET_OPEN_ET = _dt.strptime("09:30", "%H:%M").time()
_MARKET_CLOSE_ET = _dt.strptime("16:00", "%H:%M").time()
# Yahoo's pre/post-market minute data only exists inside a fixed daily
# window - roughly premarket open (4:00am ET) through the end of the
# official afterhours session (8:00pm ET). Outside that window (the
# overnight "dead zone", ~8pm to ~4am) there are no new minute bars at all.
_EXTENDED_START_ET = _dt.strptime("04:00", "%H:%M").time()
_EXTENDED_END_ET = _dt.strptime("20:00", "%H:%M").time()
_ET_ZONE = ZoneInfo("America/New_York")


def _yf_prepost_price_retry(ticker, retries=2, base_delay=0.6):
    """
    Real premarket/afterhours price via yf.Ticker(t).history(interval="1m",
    prepost=True). Same underlying chart-API endpoint as fast_info (no
    crumb/cookie auth, confirmed working on Railway), but unlike
    fast_info.last_price - which just freezes at the prior REGULAR session's
    close and doesn't move again until the next regular session opens -
    this actually carries live pre/post-market minute ticks.

    Found 2026-07-13 debugging "movers doesn't update": fast_info.last_price
    for AAPL was stuck at $315.32 (Friday's close) while the real premarket
    tape had it trading ~$316.09 - fast_info simply has no premarket data at
    all, it's not a caching or staleness bug, it's a field the endpoint
    doesn't carry. history(prepost=True) does.

    Extended 2026-07-14: found a second, related bug the same way - checked
    at ~10:20pm ET and every ticker's "last bar" was actually timestamped
    ~8:00pm, over two hours stale, because Yahoo simply stops writing
    minute bars once the official afterhours session ends. The old code
    took whatever the last available bar was and called it live regardless
    of how old it actually was, still labeling it "afterhours." Same root
    disease as the fast_info bug (a frozen value mistaken for a live one),
    different clock window. Fix: check the actual current wall-clock time
    in ET FIRST: if it falls in the overnight dead zone
    (_EXTENDED_END_ET to _EXTENDED_START_ET next day), skip the minute-bar
    fetch entirely and return session="closed" - callers fall back to
    plain daily-close pricing instead (see _yf_daily_close_pair_retry).

    Returns (price, session, error). session is one of "premarket" /
    "regular" / "afterhours" / "closed". When session == "closed", price is
    always None (there's nothing live to report) and error is always None
    (this isn't a failure, it's an expected state overnight/on weekends).
    """
    now_et = _dt.now(_ET_ZONE).time()
    if not (_EXTENDED_START_ET <= now_et < _EXTENDED_END_ET):
        return None, "closed", None

    last_exc = None
    for attempt in range(retries):
        try:
            hist = yf.Ticker(ticker).history(period="2d", interval="1m", prepost=True)
            if hist is not None and not hist.empty:
                last_ts = hist.index[-1]
                price = hist["Close"].iloc[-1]
                if price is None or (isinstance(price, float) and price != price):  # NaN check
                    last_exc = "empty last bar"
                else:
                    t_local = last_ts.time()
                    if t_local < _MARKET_OPEN_ET:
                        session = "premarket"
                    elif t_local >= _MARKET_CLOSE_ET:
                        session = "afterhours"
                    else:
                        session = "regular"
                    return float(price), session, None
            else:
                last_exc = "empty history"
        except Exception as exc:
            last_exc = str(exc)
        time.sleep(base_delay * (attempt + 1))
    return None, None, last_exc


# ---------------------------------------------------------------------------
# Daily closes, read straight from Yahoo's chart API rather than through
# yfinance's history() frame, because we need the response's `meta` block.
#
# BREAKAGE 2026-12-23. Yahoo started returning the most recent COMPLETED
# session with a null close for every equity and ETF (indices were fine, which
# is why the macro rows kept working while the tape, Movers, Heatmap, Sector
# Performance and Market Cap all went blank). The existing guard only knew how
# to drop TODAY's in-progress bar, so a finished session with a hole in it
# sailed through, the NaN failed the close check, both retries burned their
# backoff, and 58 tickers of that wedged the whole site (see the Procfile note
# about worker starvation).
#
# The important part is what we DON'T do about it: falling back to the session
# before the hole would compute every %-change against a two-day-old baseline
# and look completely normal doing it. Yahoo still publishes the missing close,
# just in meta.regularMarketPrice - and meta.regularMarketTime says which
# session that price belongs to. So it is only used to fill a specific missing
# bar when its stamp lands on that same date at or after the closing bell.
# Verified across 8 symbols on 2026-12-23: every stamp was the missing session
# at 16:00 ET. Same rule as the curve spreads and the fear ratio - a number
# from another source is only usable once its timestamp proves it describes
# the moment we are missing.
# ---------------------------------------------------------------------------

YAHOO_DAILY_URL = ("https://query1.finance.yahoo.com/v8/finance/chart/{ticker}"
                   "?range={range}&interval=1d")

_MARKET_CLOSE_HOUR_ET = 16


def _yahoo_daily_closes(ticker, range_="10d", timeout=10):
    """
    ((rows, unfilled_holes), None) or (None, error), where rows is
    [(date, close), ...] oldest first.

    Closes that are null/NaN are dropped rather than passed on as numbers.
    Today's bar is left in - callers decide whether a session in progress is
    something they want (see each one).
    """
    try:
        url = YAHOO_DAILY_URL.format(ticker=_quote(str(ticker)), range=range_)
        resp = _session.get(url, headers=YAHOO_HEADERS, timeout=timeout)
        if resp.status_code != 200:
            return None, f"HTTP {resp.status_code}"
        result = (resp.json().get("chart", {}).get("result") or [None])[0]
        if not result:
            return None, "no chart result"

        stamps = result.get("timestamp") or []
        quote = (result.get("indicators", {}).get("quote") or [{}])[0]
        raw = list(zip(stamps, quote.get("close") or []))
        if not raw:
            return None, "no daily bars"

        rows, missing = [], []
        for epoch, close in raw:
            day = _dt.fromtimestamp(epoch, _ET_ZONE).date()
            if close is None or close != close:      # null or NaN
                missing.append(day)
                continue
            rows.append((day, float(close)))

        meta = result.get("meta", {})
        meta_price = meta.get("regularMarketPrice")
        meta_epoch = meta.get("regularMarketTime")
        if missing and meta_price is not None and meta_epoch:
            stamp = _dt.fromtimestamp(meta_epoch, _ET_ZONE)
            # Only fills the exact session it is stamped with, and only once
            # that session has actually closed.
            if stamp.date() in missing and stamp.hour >= _MARKET_CLOSE_HOUR_ET:
                rows.append((stamp.date(), float(meta_price)))
                missing = [d for d in missing if d != stamp.date()]

        if not rows and not missing:
            return None, "no usable closes"
        rows.sort(key=lambda r: r[0])
        # Second value is the sessions still WITHOUT a close, so a caller can
        # tell "no data" apart from "a specific session is missing" and handle
        # the second without quietly reaching past it.
        return (rows, sorted(set(missing))), None
    except Exception as exc:
        return None, str(exc)


YAHOO_INTRADAY_URL = ("https://query1.finance.yahoo.com/v8/finance/chart/{ticker}"
                      "?range=5d&interval=5m")


def _yahoo_session_close(ticker, day, timeout=10):
    """
    Last regular-session 5-minute close on `day`, or None.

    The rescue for a session that meta can't fill: once the NEXT session
    opens, meta.regularMarketPrice describes that one instead, so the hole
    in the day before becomes unreachable through it.

    This is the closing auction's neighbour, not the official close -
    measured 2026-12-23 across six symbols it sat 1 to 6 cents away (under
    0.02% on every one), which is far below anything the page renders. It
    is used only to fill a known hole, never in preference to a real close,
    and callers get approx=True so nothing presents it as official.

    Deliberately NOT a fallback to the previous session: on the day this was
    written, Monday's close stood 4.8% from Tuesday's for NVDA, so quietly
    reaching one session further back would have invented a -4.6% move on a
    flat name. A missing baseline must stay missing rather than become a
    plausible wrong one.
    """
    try:
        url = YAHOO_INTRADAY_URL.format(ticker=_quote(str(ticker)))
        resp = _session.get(url, headers=YAHOO_HEADERS, timeout=timeout)
        if resp.status_code != 200:
            return None
        result = (resp.json().get("chart", {}).get("result") or [None])[0]
        if not result:
            return None
        quote = (result.get("indicators", {}).get("quote") or [{}])[0]
        last = None
        for epoch, close in zip(result.get("timestamp") or [], quote.get("close") or []):
            if close is None or close != close:
                continue
            stamp = _dt.fromtimestamp(epoch, _ET_ZONE)
            if stamp.date() == day and stamp.hour < _MARKET_CLOSE_HOUR_ET:
                last = float(close)
        return last
    except Exception:
        return None


def _yf_daily_close_pair_retry(ticker, retries=2, base_delay=0.6):
    """
    Today's close + the close before it, both from daily bars - used only
    when _yf_prepost_price_retry reports session="closed" (the overnight
    dead zone, ~8pm-4am ET, or a weekend). There's no live intraday tick to
    show at all in that window, so instead of a stale afterhours print this
    shows the regular session's actual performance: today's close vs
    yesterday's, which is what most brokers/sites default to once the
    trading day is fully done and extended hours have ended too.
    """
    last_exc = None
    for attempt in range(retries):
        data, err = _yahoo_daily_closes(ticker, range_="5d")
        if data:
            rows, _ = data
            if len(rows) >= 2:
                return float(rows[-1][1]), float(rows[-2][1]), None
            last_exc = "not enough daily history"
        else:
            last_exc = err
        time.sleep(base_delay * (attempt + 1))
    return None, None, last_exc


def _yf_prev_close_retry(ticker, retries=2, base_delay=0.6):
    """
    Previous REGULAR-session close via daily-interval history - NOT
    fast_info.previous_close / regular_market_previous_close.

    Found 2026-07-13, same day as the last_price bug: on Monday premarket,
    fast_info.regular_market_previous_close for NVDA returned $202.78 -
    Wednesday's close, TWO sessions stale - while the real previous close
    (Friday's) was $210.96. fast_info.previous_close returned yet another,
    also-wrong number ($210.57). Every %-change in Movers was computed off
    this bad baseline, which is why the panel looked "wrong"/frozen even
    though price and session were already fixed and genuinely live.

    Daily-interval bars don't have this problem: Yahoo only writes a daily
    bar once that session is fully closed, so during premarket the last row
    is always the correct, most-recently-completed close - no separate
    "current vs previous" field to get confused about.

        BUG FIX 2026-09-24: the note above ("Yahoo only writes a daily bar once
    that session is fully closed") is wrong DURING an open session - Yahoo
    does carry today's in-progress bar, and its Close is simply the current
    price. So from the opening bell onward this returned today's live price
    as the "previous" close, every %-change computed as price minus itself,
    and the tape, Sector Performance, Heatmap and Movers all showed a flat
    0.00% across the board. It only looked right premarket (no bar for today
    yet). Fix: drop the last bar when it is dated today in Eastern time, so
    the baseline is always the last COMPLETED session.
    """
    last_exc = None
    today_et = _dt.now(_ET_ZONE).date()
    for attempt in range(retries):
        data, err = _yahoo_daily_closes(ticker, range_="10d")
        if data:
            rows, holes = data
            # A session still in progress is not a baseline: its close is just
            # the current price, which once made every change read 0.00%.
            completed = [r for r in rows if r[0] != today_et]
            open_holes = sorted(h for h in holes if h != today_et)

            # If the most recent completed session is the one with the hole,
            # the newest close we hold is older than the baseline should be.
            # Fill that exact session or give up - never slide back a day.
            if open_holes and (not completed or open_holes[-1] > completed[-1][0]):
                rescued = _yahoo_session_close(ticker, open_holes[-1])
                if rescued is not None:
                    return float(rescued), None
                last_exc = f"no close for {open_holes[-1]}"
            elif completed:
                return float(completed[-1][1]), None
            else:
                last_exc = "no completed session"
        else:
            last_exc = err
        time.sleep(base_delay * (attempt + 1))
    return None, last_exc


def fetch_premarket_movers(tickers, max_workers=4, top_n=10):
    """
    Biggest movers by % change. Price/session come from
    _yf_prepost_price_retry (real pre/post-market ticks). prev_close comes
    from _yf_prev_close_retry (daily bars) - NOT fast_info, whose
    previous-close fields were found stale by up to 2 sessions (see that
    function's docstring). Both sources needed per ticker; fast_info is no
    longer used anywhere in this function.

    Outside the extended-hours window entirely (session == "closed", see
    _yf_prepost_price_retry) there's no live tick to show at all, so this
    falls back to _yf_daily_close_pair_retry - today's close vs
    yesterday's, i.e. the regular session's actual performance.
    """
    results = []
    errors = []

    def _one(t):
        try:
            price, session, perr = _yf_prepost_price_retry(t)
            if session == "closed":
                price, prev_close, cerr = _yf_daily_close_pair_retry(t)
            else:
                prev_close, cerr = (None, None) if price is None else _yf_prev_close_retry(t)
            if price is None:
                return {"ticker": t, "error": perr or cerr or "no price data"}
            if prev_close is None or prev_close == 0:
                return {"ticker": t, "error": cerr or "no prev close data"}
            pct = (price - prev_close) / prev_close * 100
            return {
                "ticker": t,
                "price": round(float(price), 2),
                "pct_change": round(float(pct), 2),
                "session": session,
                "market_state": None,
                "prev_close": round(float(prev_close), 2),
                "error": None,
            }
        except Exception as exc:
            return {"ticker": t, "error": str(exc)}

    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        for r in ex.map(_one, tickers):
            results.append(r)

    valid = [r for r in results if r.get("error") is None]
    for r in results:
        if r.get("error"):
            errors.append(f"{r['ticker']}: {r['error']}")

    valid.sort(key=lambda r: abs(r["pct_change"]), reverse=True)
    return valid[:top_n], errors


def fetch_market_cap_leaders(tickers, max_workers=4, top_n=10):
    """
    Top N watchlist names by market cap, with current price - a companion
    widget to fetch_premarket_movers above (that one sorts by % move, this
    one by size). Uses fast_info - see _yf_fast_info_retry docstring.
    """
    results = []
    errors = []

    def _one(t):
        try:
            info, err = _yf_fast_info_retry(t)
            if info is None:
                return {"ticker": t, "error": err or "no data"}
            cap = getattr(info, "market_cap", None)
            price = getattr(info, "last_price", None)
            if cap is None or price is None:
                return {"ticker": t, "error": "no market cap/price data"}
            return {
                "ticker": t,
                "market_cap": int(cap),
                "price": round(float(price), 2),
                "error": None,
            }
        except Exception as exc:
            return {"ticker": t, "error": str(exc)}

    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        for r in ex.map(_one, tickers):
            results.append(r)

    valid = [r for r in results if r.get("error") is None]
    for r in results:
        if r.get("error"):
            errors.append(f"{r['ticker']}: {r['error']}")

    valid.sort(key=lambda r: r["market_cap"], reverse=True)
    return valid[:top_n], errors


def fetch_heatmap_data(tickers, sector_map, max_workers=4):
    """
    Per-ticker snapshot for the sector heatmap widget (modeled on
    tradingterminal.com/heatmap, scoped to the watchlist instead of the
    whole market): market cap (box size), % change (box color), plus the
    fields the click-through popup shows (price, open/high/low/previous
    close, sector, industry, company name). `sector_map` is the
    ticker->sector lookup app.py builds from WATCHLIST_SECTORS.

    Uses fast_info ONLY for market_cap/open/day_high/day_low - see
    _yf_fast_info_retry docstring for why (the full .info call this used to
    use is blocked on Railway's cloud IP). Tradeoff: fast_info has no
    company-name or industry fields, so "name" falls back to the ticker
    symbol and "industry" falls back to "-" on the hosted deploy (both are
    populated normally when running locally, where .info still works fine).

    price/pct_change do NOT come from fast_info anymore. Found 2026-07-13,
    same debugging pass as Movers and the ticker tape: fast_info.last_price
    freezes outside regular hours, and its previous-close fields can be
    stale by multiple sessions - both bugs made every heatmap box's color
    and % wrong outside market hours. Switched to the same
    prepost-history + daily-history combo those two use.
    """
    results = []
    errors = []

    def _one(t):
        try:
            info, err = _yf_fast_info_retry(t)
            if info is None:
                return {"ticker": t, "error": err or "no data"}
            cap = getattr(info, "market_cap", None)
            price, session, perr = _yf_prepost_price_retry(t)
            if session == "closed":
                price, prev_close, cerr = _yf_daily_close_pair_retry(t)
            else:
                prev_close, cerr = _yf_prev_close_retry(t) if price is not None else (None, None)
            if cap is None or price is None:
                return {"ticker": t, "error": perr or cerr or "no market cap/price data"}
            pct = (price - prev_close) / prev_close * 100 if prev_close else 0.0
            return {
                "ticker": t,
                "name": t,
                "sector": sector_map.get(t, "Other"),
                "industry": "-",
                "market_cap": int(cap),
                "price": round(float(price), 2),
                "pct_change": round(float(pct), 2),
                "open": getattr(info, "open", None),
                "high": getattr(info, "day_high", None),
                "low": getattr(info, "day_low", None),
                "prev_close": round(float(prev_close), 2) if prev_close is not None else None,
                "error": None,
            }
        except Exception as exc:
            return {"ticker": t, "error": str(exc)}

    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        for r in ex.map(_one, tickers):
            results.append(r)

    valid = [r for r in results if r.get("error") is None]
    for r in results:
        if r.get("error"):
            errors.append(f"{r['ticker']}: {r['error']}")

    return valid, errors


def fetch_intraday_sparkline(ticker, timeout=10):
    """
    A lightweight intraday price series for the heatmap popup's sparkline
    (mirrors the little chart in tradingterminal.com's ticker popup).
    Fetched on-demand per click (see app.py's /api/sparkline route), not
    upfront for the whole watchlist - 5-minute bars for one ticker is a
    cheap yfinance call, doing that for all 55 names on every page load
    would not be. Returns a plain list of closing prices (frontend draws
    the line itself, no need to round-trip full OHLC).
    """
    try:
        hist = yf.Ticker(ticker).history(period="1d", interval="5m")
        if hist is None or hist.empty:
            return [], "no intraday data"
        closes = hist["Close"].dropna().tolist()
        return [round(float(c), 4) for c in closes], None
    except Exception as exc:
        return [], str(exc)


# ---------------------------------------------------------------------------
# CNN Fear & Greed Index - free, keyless, but needs browser-like headers
# (CNN's dataviz endpoint 418s a bare curl/requests UA without Referer/Origin).
# Also exposes the 7 underlying components, one of which (put_call_options)
# is CNN's own options put/call read - the closest we've got to a live
# put/call signal since CBOE's public CSV archives turned out to be stale.
# ---------------------------------------------------------------------------

FEAR_GREED_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://www.cnn.com/markets/fear-and-greed",
    "Origin": "https://www.cnn.com",
}

FEAR_GREED_COMPONENTS = [
    ("market_momentum_sp500", "S&P 500 Momentum"),
    ("stock_price_strength", "Price Strength"),
    ("stock_price_breadth", "Price Breadth"),
    ("put_call_options", "Put/Call Options"),
    ("market_volatility_vix", "Market Volatility"),
    ("junk_bond_demand", "Junk Bond Demand"),
    ("safe_haven_demand", "Safe Haven Demand"),
]


def fetch_fear_greed(timeout=10):
    url = "https://production.dataviz.cnn.io/index/fearandgreed/graphdata"
    try:
        resp = _session.get(url, headers=FEAR_GREED_HEADERS, timeout=timeout)
        if resp.status_code != 200:
            return {"score": None, "rating": None, "components": [], "error": f"HTTP {resp.status_code}"}
        data = resp.json()
        fg = data.get("fear_and_greed", {})
        components = []
        for key, label in FEAR_GREED_COMPONENTS:
            c = data.get(key, {})
            components.append({
                "label": label,
                "score": round(c.get("score"), 1) if isinstance(c.get("score"), (int, float)) else None,
                "rating": c.get("rating"),
            })
        return {
            "score": round(fg.get("score"), 1) if isinstance(fg.get("score"), (int, float)) else None,
            "rating": fg.get("rating"),
            "previous_close": fg.get("previous_close"),
            "previous_1_week": fg.get("previous_1_week"),
            "previous_1_month": fg.get("previous_1_month"),
            "previous_1_year": fg.get("previous_1_year"),
            "components": components,
            "error": None,
        }
    except Exception as exc:
        return {"score": None, "rating": None, "components": [], "error": str(exc)}


# ---------------------------------------------------------------------------
# Sector heatmap - SPDR sector ETFs, reuses the tape's price/pct_change logic
# ---------------------------------------------------------------------------

SECTOR_ETFS = [
    ("XLK", "Technology"), ("XLF", "Financials"), ("XLE", "Energy"),
    ("XLV", "Health Care"), ("XLY", "Cons. Discretionary"), ("XLP", "Cons. Staples"),
    ("XLI", "Industrials"), ("XLB", "Materials"), ("XLRE", "Real Estate"),
    ("XLU", "Utilities"), ("XLC", "Communication"),
]


def fetch_sector_heatmap():
    labels = dict(SECTOR_ETFS)
    rows = fetch_ticker_tape([t for t, _ in SECTOR_ETFS])
    for r in rows:
        r["sector"] = labels.get(r["ticker"], r["ticker"])
    return rows


# ---------------------------------------------------------------------------
# VIX / VIX9D term structure - free via yfinance, no options chain needed.
# VIX9D < VIX (contango) = calm/normal. VIX9D > VIX (backwardation) = stress.
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# VIX term structure and the "fear ratio" (Billy's name for VIX / VIX3M).
#
# VIX is the option market's expected S&P move over the next 30 days; VIX3M is
# the same thing over 3 months. Dividing one by the other asks whether the
# near-term forecast is calmer than the long-term one:
#
#   below 1.00  contango       near term calmer than long term; premium pays
#   above 1.00  backwardation  the storm is here now; what hurt short-premium
#                              books in Feb 2018, Mar 2020 and Aug 2024
#
# THE TIMING TRAP (found 2026-10-19). VIX publishes pre-market from about
# 3am ET; VIX3M only ticks once the cash session opens at 9:30. So before the
# open, a naive VIX/VIX3M divides a live numerator by the PREVIOUS SESSION'S
# denominator. On the morning this was built: VIX 18.80 (8:06am today) over
# VIX3M 20.50 (Friday 4:15pm) = 0.917, while the real matched close was
# 19.99/20.50 = 0.975. The error is directional, not random - it always reads
# calmer than reality, because VIX3M hasn't repriced whatever is moving VIX.
# And this ratio is a stand-aside trigger, so a wrong read changes whether a
# trade gets put on. Same family as the 3m10s spread bug: both legs must come
# from the same session or the number is fiction.
# ---------------------------------------------------------------------------

VOL_INDEX_TICKERS = {"vix": "^VIX", "vix9d": "^VIX9D", "vix3m": "^VIX3M"}

YAHOO_CHART_URL = ("https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
                   "?range=1mo&interval=1d")

# Billy's bands. The 0.95-1.00 band is named "Elevated" - his original table
# jumped from "Caution" (0.85-0.95) straight to "Stand aside" (above 1.00),
# leaving Friday's 0.975 unlabelled, which he described as "the storm was
# almost overhead".
FEAR_RATIO_BANDS = [
    (0.85, "Comfortable", "calm",
     "The near-term forecast is calmer than the three-month one. Normal contango, and the condition where selling premium is paid to wait."),
    (0.95, "Caution", "watch",
     "Still contango, but the gap is closing. The market is starting to price near-term risk it wasn't pricing before. Keep size honest."),
    (1.00, "Elevated", "elevated",
     "Nearly flat. The storm is close enough that short-dated premium is no longer being paid much to carry it. Size down and shorten duration."),
    (None, "Stand aside", "stress",
     "Backwardation: near-term fear now exceeds three-month fear. This is the stress trigger. It is what February 2018, March 2020 and August 2024 looked like on the way in."),
]


def fear_ratio_band(ratio):
    """(label, tone, meaning) for a VIX/VIX3M reading."""
    if ratio is None:
        return None, None, None
    for ceiling, label, tone, meaning in FEAR_RATIO_BANDS:
        if ceiling is None or ratio < ceiling:
            return label, tone, meaning
    return None, None, None


def _yahoo_index_series(symbol, timeout=10):
    """
    {"last": 18.8, "stamp": datetime, "session": "2026-10-19",
     "closes": {"2026-10-16": 19.99, ...}} for one index, or None.

    Daily closes come back alongside the live quote in the same response, so
    the matched-session fallback costs no extra request.
    """
    try:
        resp = _session.get(YAHOO_CHART_URL.format(symbol=symbol),
                            headers=YAHOO_HEADERS, timeout=timeout)
        if resp.status_code != 200:
            return None
        result = resp.json()["chart"]["result"][0]
        meta = result.get("meta", {})
        last = meta.get("regularMarketPrice")
        stamp_epoch = meta.get("regularMarketTime")
        stamp = (_dt.fromtimestamp(stamp_epoch, _ET_ZONE) if stamp_epoch else None)

        closes = {}
        stamps = result.get("timestamp") or []
        quote = (result.get("indicators", {}).get("quote") or [{}])[0]
        for epoch, close in zip(stamps, quote.get("close") or []):
            if close is None:
                continue
            closes[_dt.fromtimestamp(epoch, _ET_ZONE).date().isoformat()] = round(float(close), 2)

        return {
            "last": round(float(last), 2) if last is not None else None,
            "stamp": stamp,
            "session": stamp.date().isoformat() if stamp else None,
            "closes": closes,
        }
    except Exception:
        return None


def _matched_close_ratio(vix_closes, vix3m_closes, today_iso):
    """
    (ratio, prior_ratio, date) from the last COMPLETED session both indexes
    closed. Today is excluded even when both have a bar, because an in-progress
    daily bar is not a close - the same mistake that once made every tape
    change read 0.00%.
    """
    shared = sorted(d for d in (set(vix_closes) & set(vix3m_closes)) if d < today_iso)
    if not shared:
        return None, None, None

    def ratio_on(day):
        v, v3 = vix_closes.get(day), vix3m_closes.get(day)
        return round(v / v3, 3) if v and v3 else None

    latest = shared[-1]
    prior = ratio_on(shared[-2]) if len(shared) > 1 else None
    return ratio_on(latest), prior, latest


def fetch_vix_snapshot():
    """VIX/VIX9D term structure plus the VIX/VIX3M fear ratio."""
    blank = {"vix": None, "vix9d": None, "vix3m": None, "term_structure": None,
             "spread": None, "fear_ratio": None, "error": "no price"}
    try:
        series = {key: _yahoo_index_series(sym) for key, sym in VOL_INDEX_TICKERS.items()}
        vix, vix9d, vix3m = series["vix"], series["vix9d"], series["vix3m"]
        if not vix or vix["last"] is None:
            return blank

        out = {
            "vix": vix["last"],
            "vix9d": vix9d["last"] if vix9d else None,
            "vix3m": vix3m["last"] if vix3m else None,
            "term_structure": None,
            "spread": None,
            "fear_ratio": None,
            "error": None,
        }
        # Same session rule as the fear ratio below. VIX9D stops ticking at the
        # close while VIX publishes pre-market, so comparing them across
        # sessions flipped this label to "backwardation" purely on the clock -
        # it read that way on the live site the morning the fear ratio shipped.
        if out["vix9d"] is not None and vix9d and vix["session"] == vix9d["session"]:
            out["term_structure"] = "contango" if out["vix9d"] < out["vix"] else "backwardation"
            out["spread"] = round(out["vix"] - out["vix9d"], 2)

        if vix3m and vix3m["last"]:
            today_iso = _dt.now(_ET_ZONE).date().isoformat()
            same_session = bool(vix["session"] and vix3m["session"]
                                and vix["session"] == vix3m["session"])

            if same_session:
                value = round(vix["last"] / vix3m["last"], 3)
                # Compare a live reading against the LAST COMPLETED session, not
                # the one before it - _matched_close_ratio's second return value
                # is the session prior to its first, which is the right "prior"
                # only when the first is itself today's headline number.
                prior, _, _ = _matched_close_ratio(vix["closes"], vix3m["closes"], today_iso)
                ratio = {"value": value, "source": "live",
                         "as_of": vix3m["stamp"].isoformat() if vix3m["stamp"] else None,
                         "vix": vix["last"], "vix3m": vix3m["last"], "prior": prior}
            else:
                # Legs are from different sessions - the live pair would read
                # calmer than the truth. Show the last matched close instead.
                value, prior, day = _matched_close_ratio(vix["closes"], vix3m["closes"], today_iso)
                if value is None:
                    return out
                ratio = {"value": value, "source": "close", "as_of": day,
                         "vix": vix["closes"].get(day), "vix3m": vix3m["closes"].get(day),
                         "prior": prior,
                         "live_vix": vix["last"], "live_vix_at": vix["stamp"].isoformat() if vix["stamp"] else None,
                         "vix3m_at": vix3m["stamp"].isoformat() if vix3m["stamp"] else None}

            label, tone, meaning = fear_ratio_band(ratio["value"])
            ratio["band"], ratio["tone"], ratio["meaning"] = label, tone, meaning
            ratio["structure"] = "backwardation" if ratio["value"] >= 1.0 else "contango"
            if ratio.get("prior") is not None:
                ratio["change"] = round(ratio["value"] - ratio["prior"], 3)
            out["fear_ratio"] = ratio

        return out
    except Exception as exc:
        return dict(blank, error=str(exc))


# ---------------------------------------------------------------------------
# Treasury yields - free via yfinance index tickers, no scaling needed
# (fast_info.last_price is already the direct yield %, e.g. 4.57 = 4.57%).
# ---------------------------------------------------------------------------

TREASURY_TICKERS = [
    ("^IRX", "3-Month"), ("^FVX", "5-Year"), ("^TNX", "10-Year"), ("^TYX", "30-Year"),
]

# Tenors shown in the macro snapshot, in curve order. 2-Year and 7-Year have no
# reliable free intraday series (Yahoo's 2YY=F futures quote disagrees with the
# cash curve by ~40bp), so they come from Treasury's official daily par yield
# curve instead - a day-end number, flagged as such in the UI.
YIELD_ROWS = [
    ("3-Month", "^IRX", "BC_3MONTH"),
    ("2-Year", None, "BC_2YEAR"),
    ("5-Year", "^FVX", "BC_5YEAR"),
    ("7-Year", None, "BC_7YEAR"),
    ("10-Year", "^TNX", "BC_10YEAR"),
    ("30-Year", "^TYX", "BC_30YEAR"),
]

TREASURY_CURVE_URL = ("https://home.treasury.gov/resource-center/data-chart-center/"
                      "interest-rates/pages/xml?data=daily_treasury_yield_curve"
                      "&field_tdr_date_value_month={month}")


def fetch_treasury_curve(timeout=15):
    """Treasury's official daily par yield curve: the last two published days.
    Returns (latest_dict, prior_dict, latest_date_iso) - dicts keyed BC_2YEAR etc."""
    rows = []
    today = _dt.now()
    months = [today.strftime("%Y%m")]
    if today.day <= 5:  # early in the month, reach back for a prior business day
        prev = (today.replace(day=1) - _timedelta(days=1))
        months.append(prev.strftime("%Y%m"))
    ns = {"a": "http://www.w3.org/2005/Atom",
          "m": "http://schemas.microsoft.com/ado/2007/08/dataservices/metadata",
          "d": "http://schemas.microsoft.com/ado/2007/08/dataservices"}
    for month in months:
        try:
            resp = _session.get(TREASURY_CURVE_URL.format(month=month),
                                headers=YAHOO_HEADERS, timeout=timeout)
            if resp.status_code != 200:
                continue
            root = ET.fromstring(resp.content)
            for entry in root.findall("a:entry", ns):
                props = entry.find("a:content/m:properties", ns)
                if props is None:
                    continue
                row = {child.tag.split("}")[1]: child.text for child in props}
                if row.get("NEW_DATE"):
                    rows.append(row)
        except Exception:
            continue
    if not rows:
        return None, None, None
    rows.sort(key=lambda r: r["NEW_DATE"])
    latest = rows[-1]
    prior = rows[-2] if len(rows) > 1 else None
    return latest, prior, latest["NEW_DATE"][:10]


# ---------------------------------------------------------------------------
# Live yields for every tenor, including 2Y and 7Y.
#
# Yahoo only publishes four Treasury yield indices (^IRX 3M, ^FVX 5Y, ^TNX 10Y,
# ^TYX 30Y) - there is no 2Y or 7Y - which is why those two rows used to show a
# once-a-day Treasury curve value while their neighbours ticked live.
#
# CBOT's micro yield futures (2YY=F, 5YY=F, ...) look like the obvious fix and
# are not: they barely trade. Checked 2026-10-15 against the cash market,
# 5YY=F quoted 3.78 while ^FVX was 4.88, and 2YY=F's last print was from the
# previous afternoon. Rejected - a stale quote that renders as a plausible
# number is the exact failure this project keeps getting bitten by.
#
# CNBC's quote service carries the cash market for all six tenors and stamps
# them with one shared quote time, which is what makes live curve spreads
# honest (see build_yield_spreads). Keyless, no registration.
# ---------------------------------------------------------------------------

CNBC_QUOTE_URL = ("https://quote.cnbc.com/quote-html-webservice/restQuote/"
                  "symbolType/symbol?symbols={symbols}&requestMethod=itv&noform=1"
                  "&partnerId=2&fund=1&exthrs=1&output=json&events=1")

# CNBC 403s requests' default "python-requests/x.y" User-Agent. Confirmed
# 2026-10-15: identical URL returns 200 with a browser UA (or with NO
# User-Agent at all) and 403 with the requests default, from the same IP.
# This cost a deploy - the fallbacks held, so nothing broke visibly, the
# feature was just silently inert.
CNBC_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/140.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://www.cnbc.com/",
}

CNBC_YIELD_SYMBOLS = {
    "3-Month": "US3M",
    "2-Year": "US2Y",
    "5-Year": "US5Y",
    "7-Year": "US7Y",
    "10-Year": "US10Y",
    "30-Year": "US30Y",
}

# Legs of a spread must be quoted close enough together to be comparable.
CNBC_MAX_LEG_SKEW_SECONDS = 600


def _cnbc_num(value):
    """'4.949%' or '-0.141' -> float. None if it doesn't parse."""
    try:
        return float(str(value).replace("%", "").replace(",", "").strip())
    except (TypeError, ValueError, AttributeError):
        return None


def fetch_cnbc_yields(timeout=10):
    """
    {"2-Year": {"pct": 4.721, "change_bps": -8.1, "as_of": "2026-10-15T09:19:56-04:00",
                "stale": False}, ...} or None if the call fails.

    Returns None rather than a partial set: a spread built from a mix of live
    and missing legs is worse than no live spread at all.
    """
    try:
        url = CNBC_QUOTE_URL.format(symbols="|".join(CNBC_YIELD_SYMBOLS.values()))
        resp = _session.get(url, headers=CNBC_HEADERS, timeout=timeout)
        if resp.status_code != 200:
            return None
        quotes = resp.json().get("FormattedQuoteResult", {}).get("FormattedQuote", [])
        by_symbol = {q.get("symbol"): q for q in quotes}

        today = _dt.now(_ET_ZONE).date()
        out = {}
        for label, symbol in CNBC_YIELD_SYMBOLS.items():
            q = by_symbol.get(symbol)
            if not q:
                return None
            pct = _cnbc_num(q.get("last"))
            if pct is None or not 0 < pct < 25:   # sanity band: a Treasury yield, not a price
                return None
            change = _cnbc_num(q.get("change"))
            prev = _cnbc_num(q.get("previous_day_closing"))
            if change is None and prev is not None:
                change = pct - prev
            stamp = _parse_cnbc_time(q.get("last_time"))
            out[label] = {
                "pct": round(pct, 3),
                "change_bps": round(change * 100, 1) if change is not None else None,
                "as_of": q.get("last_time"),
                "stamp": stamp,
                # Outside cash-market hours CNBC keeps serving the last print,
                # so a quote from an earlier day is flagged rather than passed
                # off as live.
                "stale": bool(stamp and stamp.date() != today),
                "market_status": q.get("curmktstatus"),
            }
        return out
    except Exception:
        return None


def _parse_cnbc_time(value):
    """'2026-10-15T09:19:56.000-0400' -> aware datetime, or None."""
    if not value:
        return None
    text = str(value).replace(".000", "")
    if len(text) >= 5 and text[-5] in "+-" and text[-3] != ":":
        text = text[:-2] + ":" + text[-2:]   # -0400 -> -04:00 for fromisoformat
    try:
        return _dt.fromisoformat(text)
    except ValueError:
        return None


def _curve_val(row, key):
    try:
        return float(row.get(key)) if row and row.get(key) else None
    except (TypeError, ValueError):
        return None


def fetch_treasury_yields():
    """Yield per tenor with its day's move in basis points.

    Three sources, in order of preference:
      1. CNBC's cash-market quotes - all six tenors, one shared quote time.
         This is what gives 2Y and 7Y a live number (added 2026-10-15; before
         it they sat at a once-a-day Treasury value while 3M/5Y/10Y/30Y
         ticked beside them, which is what Billy noticed).
      2. yfinance, for the four tenors Yahoo publishes an index for.
      3. Treasury's own daily par curve, as the floor.

    Every row also keeps its same-day Treasury close in curve_pct, so spreads
    always have an apples-to-apples fallback available.
    """
    latest, prior, curve_date = fetch_treasury_curve()
    cnbc = fetch_cnbc_yields() or {}
    out = []
    for label, ticker, curve_key in YIELD_ROWS:
        row = {"label": label, "ticker": ticker, "yield_pct": None, "change_bps": None,
               "source": None, "as_of": None, "error": None,
               # Same-day Treasury close values are kept alongside the live ones so
               # curve spreads can be computed apples-to-apples (see build_yield_spreads).
               "curve_pct": None, "curve_change_bps": None, "curve_date": curve_date}
        curve_val = _curve_val(latest, curve_key)
        if curve_val is not None:
            row["curve_pct"] = round(curve_val, 3)
            curve_prev = _curve_val(prior, curve_key)
            if curve_prev is not None:
                row["curve_change_bps"] = round((curve_val - curve_prev) * 100, 1)

        quote = cnbc.get(label)
        if quote and not quote["stale"]:
            row["yield_pct"] = quote["pct"]
            row["change_bps"] = quote["change_bps"]
            row["source"] = "live"
            row["as_of"] = quote["as_of"]
            row["quote_time"] = quote["as_of"]

        if row["yield_pct"] is None and ticker:
            try:
                fast = yf.Ticker(ticker).fast_info
                last = getattr(fast, "last_price", None)
                prev_close = getattr(fast, "previous_close", None)
                if last is not None:
                    row["yield_pct"] = round(float(last), 3)
                    row["source"] = "live"
                    if prev_close:
                        row["change_bps"] = round((float(last) - float(prev_close)) * 100, 1)
            except Exception as exc:
                row["error"] = str(exc)

        # A stale CNBC print (weekend, overnight) still beats a curve value
        # that can be a full business day older - but it's labelled as a close.
        if row["yield_pct"] is None and quote:
            row["yield_pct"] = quote["pct"]
            row["change_bps"] = quote["change_bps"]
            row["source"] = "close"
            row["as_of"] = quote["as_of"]

        if row["yield_pct"] is None and row["curve_pct"] is not None:
            row["yield_pct"] = row["curve_pct"]
            row["change_bps"] = row["curve_change_bps"]
            row["source"] = "treasury"
            row["as_of"] = curve_date
        out.append(row)
    return out


def build_yield_spreads(yields):
    """Curve spreads in bps. 2s10s is the classic growth/recession read;
    3m10y is the version the NY Fed's recession model uses.

    These used to be pinned to Treasury's daily curve for both legs. That was
    not conservatism for its own sake: in September a live 10Y against a
    day-old 2Y put 3m10s at 108.6bp when the real same-day number was 92bp,
    and the daily "change" was meaningless. Apples-to-apples and a day old
    beat live and wrong.

    Now that CNBC gives every tenor a live quote on one shared timestamp
    (2026-10-15), the spreads can be live without that trade-off - but only
    when both legs really are from the same moment. _live_leg() enforces
    that; anything else falls back to the curve and says so in `source`.
    """
    by_label = {y["label"]: y for y in yields}

    def _live_leg(row):
        """(pct, change_bps, stamp) if this row is a live quote we can pair."""
        if not row or row.get("source") != "live" or row.get("quote_time") is None:
            return None
        if row.get("yield_pct") is None or row.get("change_bps") is None:
            return None
        stamp = _parse_cnbc_time(row["quote_time"])
        return (row["yield_pct"], row["change_bps"], stamp) if stamp else None

    def spread(long_label, short_label, name, note):
        a, b = by_label.get(long_label), by_label.get(short_label)
        if not a or not b:
            return None

        live_a, live_b = _live_leg(a), _live_leg(b)
        if live_a and live_b:
            skew = abs((live_a[2] - live_b[2]).total_seconds())
            if skew <= CNBC_MAX_LEG_SKEW_SECONDS:
                return {"label": name,
                        "bps": round((live_a[0] - live_b[0]) * 100, 1),
                        "change_bps": round(live_a[1] - live_b[1], 1),
                        "inverted": live_a[0] < live_b[0],
                        "as_of": a.get("quote_time"),
                        "source": "live",
                        "note": note}

        if a.get("curve_pct") is None or b.get("curve_pct") is None:
            return None
        bps = round((a["curve_pct"] - b["curve_pct"]) * 100, 1)
        change = None
        if a.get("curve_change_bps") is not None and b.get("curve_change_bps") is not None:
            change = round(a["curve_change_bps"] - b["curve_change_bps"], 1)
        return {"label": name, "bps": bps, "change_bps": change,
                "inverted": bps < 0, "as_of": a.get("curve_date"),
                "source": "treasury", "note": note}

    out = [
        spread("10-Year", "2-Year", "2s10s", "10-Year minus 2-Year. Negative (inverted) has preceded every modern recession; steepening off an inversion is the part that usually coincides with trouble."),
        spread("10-Year", "3-Month", "3m10s", "10-Year minus 3-Month. The spread the NY Fed's own recession model runs on."),
    ]
    return [x for x in out if x]


# ---------------------------------------------------------------------------
# Credit spreads - ICE BofA option-adjusted spreads via FRED's public CSV
# endpoint (no API key needed). The high-yield OAS is the premium junk
# issuers pay over Treasuries: the cleanest single read on whether credit
# markets are relaxed or scared, and it usually moves before equities do.
#
# Caveat baked into the UI: ICE BofA data lands on FRED with a 1-3 business
# day lag, so this is a trend gauge, not a live tick. HYG (the big junk-bond
# ETF) is fetched alongside it as a same-day cross-check.
# ---------------------------------------------------------------------------

FRED_CSV = "https://fred.stlouisfed.org/graph/fredgraph.csv?id={series}"
HY_OAS_SERIES = "BAMLH0A0HYM2"   # ICE BofA US High Yield Index OAS, in percent
IG_OAS_SERIES = "BAMLC0A0CM"     # ICE BofA US Corporate (investment grade) OAS


# ---------------------------------------------------------------------------
# Monthly macro - the slow-moving prints, kept deliberately OUT of the live
# Macro Snapshot. Everything in that panel ticks daily or faster; a number
# that is identical for thirty days sitting beside it just teaches the eye to
# skip that corner of the screen. These get their own strip, where the useful
# thing is the twelve-month shape rather than the latest figure.
#
# Conference Board Consumer Confidence is deliberately absent: it is licensed,
# so there is no free series for the level. It reaches the dashboard as an
# Economic Calendar release instead (2026-12-23: 92.2 against 101.6 expected).
# ---------------------------------------------------------------------------

MONTHLY_MACRO_SERIES = [
    {
        "key": "umich_sentiment",
        "label": "Consumer Sentiment",
        "series": "UMCSENT",
        "unit": "index",
        "source": "University of Michigan, via the St. Louis Fed",
        "what": "A monthly survey asking households how they feel about their own finances and the economy ahead. It is a soft number - what people say, not what they spend - but it leads discretionary spending often enough to be worth watching.",
        "trade": "Confidence is a regime gauge, not a trigger. Falling confidence alongside widening credit spreads is the combination that precedes the kind of broad risk-off move that hurts a short-premium book; falling confidence on its own, with credit calm, has historically been noise more often than signal.",
        # Higher is better for this one.
        "good": "up",
    },
    {
        "key": "umich_infexp",
        "label": "Inflation Expectations (1y)",
        "series": "MICH",
        "unit": "percent",
        "source": "University of Michigan, via the St. Louis Fed",
        "what": "What households expect prices to do over the next twelve months. The Fed watches it closely, because expectations that drift upward tend to become actual inflation through wage demands.",
        "trade": "This is the consumer-survey number with the most direct line to rates. Expectations running away from target argues the Fed stays restrictive for longer, which shows up in the front end of the curve and in the fear ratio before it shows up in equities.",
        "good": "down",
    },
]

MONTHLY_MACRO_HISTORY = 12


def fetch_monthly_macro(timeout=20):
    """
    One tile per series: latest level, the month-on-month move, and the last
    twelve observations for a sparkline. Uses the same _fred_get path as the
    HY spread, so it inherits that fetcher's TLS handling rather than adding
    another way to talk to FRED.

    A series that fails returns a tile carrying its error instead of being
    dropped, so a missing number reads as missing rather than as absent.
    """
    tiles = []
    for spec in MONTHLY_MACRO_SERIES:
        tile = {k: spec[k] for k in ("key", "label", "unit", "source", "what", "trade", "good")}
        tile.update(value=None, prior=None, change=None, as_of=None, history=[], error=None)
        try:
            resp = _fred_get(FRED_CSV.format(series=spec["series"]), timeout=timeout)
            if resp.status_code != 200:
                tile["error"] = f"HTTP {resp.status_code}"
                tiles.append(tile)
                continue
            rows = _parse_fred_csv(resp.text)
            if not rows:
                tile["error"] = "no usable rows"
                tiles.append(tile)
                continue
            tile["as_of"] = rows[-1][0]
            tile["value"] = round(rows[-1][1], 1)
            if len(rows) > 1:
                tile["prior"] = round(rows[-2][1], 1)
                tile["change"] = round(rows[-1][1] - rows[-2][1], 1)
            tile["history"] = [{"date": d, "value": round(v, 1)}
                               for d, v in rows[-MONTHLY_MACRO_HISTORY:]]
        except Exception as exc:
            tile["error"] = str(exc)
        tiles.append(tile)
    return tiles


def _parse_fred_csv(text):
    """FRED CSV -> [(date, value)] in file order. FRED writes '.' for
    holidays/missing days; those rows are skipped."""
    rows = []
    for line in text.strip().splitlines()[1:]:
        parts = line.split(",")
        if len(parts) < 2:
            continue
        date, raw = parts[0].strip(), parts[1].strip()
        if not raw or raw == ".":
            continue
        try:
            rows.append((date, float(raw)))
        except ValueError:
            continue
    return rows


def _fred_get(url, timeout=20):
    """FRED's edge drops plain `requests` connections (verified 2026-10-13: the
    same URL returns 200 to curl and times out from requests, both locally and
    from Railway - a TLS-fingerprint block, not an IP block). curl_cffi
    impersonates a real Chrome handshake and gets through; plain requests is
    kept as a fallback in case curl_cffi is ever unavailable."""
    try:
        from curl_cffi import requests as _cffi
        return _cffi.get(url, impersonate="chrome", timeout=timeout)
    except ImportError:
        return _session.get(url, headers=YAHOO_HEADERS, timeout=timeout)


def _fred_last_two(series, timeout=20):
    """(latest_value, latest_date, prior_value, error) from a FRED CSV series, in percent."""
    try:
        resp = _fred_get(FRED_CSV.format(series=series), timeout=timeout)
        if resp.status_code != 200:
            return None, None, None, f"FRED {series} HTTP {resp.status_code}"
        rows = _parse_fred_csv(resp.text)
        if not rows:
            return None, None, None, f"FRED {series}: no usable rows"
        latest_date, latest = rows[-1]
        prior = rows[-2][1] if len(rows) > 1 else None
        return latest, latest_date, prior, None
    except Exception as exc:
        return None, None, None, f"FRED {series}: {exc}"


def fetch_credit_spreads():
    """High-yield (and investment-grade) OAS in bps, plus HYG as a live proxy."""
    out = {"hy_bps": None, "hy_change_bps": None, "as_of": None,
           "ig_bps": None, "hy_ig_ratio": None,
           "hyg_pct": None, "hyg_price": None, "error": None}

    hy, hy_date, hy_prior, hy_err = _fred_last_two(HY_OAS_SERIES)
    if hy is not None:
        out["hy_bps"] = round(hy * 100, 1)          # FRED publishes percent, show bps
        out["as_of"] = hy_date
        if hy_prior is not None:
            out["hy_change_bps"] = round((hy - hy_prior) * 100, 1)
    else:
        out["error"] = hy_err

    ig, _ig_date, _ig_prior, _ig_err = _fred_last_two(IG_OAS_SERIES)
    if ig is not None:
        out["ig_bps"] = round(ig * 100, 1)
        if hy is not None and ig:
            # How many times more compensation junk demands vs investment grade.
            out["hy_ig_ratio"] = round(hy / ig, 2)

    # Same-day sanity check: HYG trades live, the OAS series does not.
    try:
        price, session_state, _perr = _yf_prepost_price_retry("HYG")
        if session_state == "closed":
            price, prev, _cerr = _yf_daily_close_pair_retry("HYG")
        else:
            prev, _cerr = _yf_prev_close_retry("HYG") if price is not None else (None, None)
        if price is not None and prev:
            out["hyg_price"] = round(float(price), 2)
            out["hyg_pct"] = round((float(price) - float(prev)) / float(prev) * 100, 2) + 0.0  # avoid "-0"
    except Exception:
        pass

    return out


# ---------------------------------------------------------------------------
# Fed policy rate - NY Fed reference rates API (free, keyless, no scraping).
# EFFR is where fed funds actually trades; targetRateFrom/To is the FOMC's
# current target range, straight from the same record.
# ---------------------------------------------------------------------------

def fetch_fed_rates(timeout=12):
    url = "https://markets.newyorkfed.org/api/rates/unsecured/effr/last/2.json"
    try:
        resp = _session.get(url, headers=YAHOO_HEADERS, timeout=timeout)
        if resp.status_code != 200:
            return {"error": f"NY Fed HTTP {resp.status_code}"}
        rates = (resp.json() or {}).get("refRates") or []
        if not rates:
            return {"error": "no EFFR data"}
        latest = rates[0]
        prior = rates[1] if len(rates) > 1 else None
        effr = latest.get("percentRate")
        change = None
        if prior and prior.get("percentRate") is not None and effr is not None:
            change = round((float(effr) - float(prior["percentRate"])) * 100, 1)
        return {
            "effr": effr,
            "change_bps": change,
            "target_from": latest.get("targetRateFrom"),
            "target_to": latest.get("targetRateTo"),
            "as_of": latest.get("effectiveDate"),
            "volume_bn": latest.get("volumeInBillions"),
            "error": None,
        }
    except Exception as exc:
        return {"error": str(exc)}


# ---------------------------------------------------------------------------
# Treasury auctions - TreasuryDirect's public API (free, keyless).
# Upcoming = what's being sold and when; results = how the sale went.
# Bid-to-cover (total bids / amount sold) and the indirect share (a proxy for
# foreign/central-bank demand) are the two numbers that move yields when an
# auction goes badly.
# ---------------------------------------------------------------------------

TD_BASE = "https://www.treasurydirect.gov/TA_WS/securities/"
# Bills are mostly cash-management noise; notes/bonds/TIPS/FRNs are the auctions
# that actually move the long end. Bills kept but flagged so the UI can dim them.
COUPON_TYPES = {"Note", "Bond", "TIPS", "FRN"}


def _td_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _td_row(item):
    total = _td_float(item.get("totalAccepted"))
    indirect = _td_float(item.get("indirectBidderAccepted"))
    high = _td_float(item.get("highYield")) or _td_float(item.get("highDiscountRate"))
    sec_type = item.get("securityType")
    return {
        "term": item.get("securityTerm"),
        "type": sec_type,
        "coupon_auction": sec_type in COUPON_TYPES,
        "auction_date": (item.get("auctionDate") or "")[:10],
        "issue_date": (item.get("issueDate") or "")[:10],
        "offering_bn": round(_td_float(item.get("offeringAmount")) / 1e9, 1) if _td_float(item.get("offeringAmount")) else None,
        "high_rate": round(high, 3) if high is not None else None,
        "rate_kind": "yield" if _td_float(item.get("highYield")) is not None else "discount",
        "bid_to_cover": round(_td_float(item.get("bidToCoverRatio")), 2) if _td_float(item.get("bidToCoverRatio")) else None,
        "indirect_pct": round(indirect / total * 100, 1) if (indirect and total) else None,
        "reopening": item.get("reopening") == "Yes",
        "cusip": item.get("cusip"),
    }


def fetch_treasury_auctions(timeout=15, days_back=10):
    upcoming, results, errors = [], [], []
    try:
        resp = _session.get(TD_BASE + "upcoming", params={"format": "json"},
                            headers=YAHOO_HEADERS, timeout=timeout)
        if resp.status_code == 200:
            upcoming = [_td_row(x) for x in (resp.json() or [])]
            upcoming.sort(key=lambda r: (r["auction_date"], not r["coupon_auction"]))
        else:
            errors.append(f"Auctions upcoming HTTP {resp.status_code}")
    except Exception as exc:
        errors.append(f"Auctions upcoming: {exc}")
    try:
        resp = _session.get(TD_BASE + "auctioned", params={"format": "json", "days": days_back},
                            headers=YAHOO_HEADERS, timeout=timeout)
        if resp.status_code == 200:
            rows = [_td_row(x) for x in (resp.json() or [])]
            seen = set()
            for row in sorted(rows, key=lambda r: r["auction_date"], reverse=True):
                key = (row["auction_date"], row["term"], row["type"])
                if key in seen:
                    continue
                seen.add(key)
                results.append(row)
        else:
            errors.append(f"Auction results HTTP {resp.status_code}")
    except Exception as exc:
        errors.append(f"Auction results: {exc}")
    return {"upcoming": upcoming[:12], "results": results[:12], "errors": errors}


# ---------------------------------------------------------------------------
# BLS direct-API fallback for CPI actuals (added 2026-07-14).
#
# Bug: Nasdaq's economicevents feed (used for the whole econ calendar) can
# sit with actual="&nbsp;" on CPI rows for hours after the real number is
# out and being reported everywhere - confirmed live on 2026-07-14: Nasdaq's
# US CPI rows were still blank ~30 min after the 8:30am ET release while
# BLS's own public API already had the new datapoint. This isn't a caching
# problem on our end (lowering CACHE_TTL["calendar"] doesn't help if the
# upstream source itself hasn't populated the field) - it's Nasdaq's own
# backfill lag.
#
# Fix: BLS publishes the raw index series via a free, no-key-required public
# API (api.bls.gov/publicAPI/v1) that updates the instant they release -
# no lag, because we're reading the same series the index level itself
# comes from, not waiting on a third party to copy the number into a
# calendar feed. We compute MoM/YoY % ourselves from the two most recent
# datapoints and use that to patch Nasdaq's blank CPI actual fields.
#
# Series used (all "CPI-U, US city average"):
#   CUUR0000SA0     - All items, NSA   -> CPI (YoY) convention
#   CUSR0000SA0     - All items, SA    -> CPI (MoM) convention
#   CUUR0000SA0L1E  - Core (ex food/energy), NSA -> Core CPI (YoY)
#   CUSR0000SA0L1E  - Core (ex food/energy), SA  -> Core CPI (MoM)
# (Matches standard convention: headline/core MoM is reported seasonally
# adjusted, YoY is reported not-seasonally-adjusted - confirmed by
# reproducing publicly-reported June 2026 figures from this same data:
# CPI MoM -0.4%, CPI YoY +3.5%, Core CPI MoM ~0.0%, Core CPI YoY +2.6%.)
#
# Unregistered BLS API calls are rate-limited to 25/day/IP, so this is NOT
# called on every /api/calendar build - app.py caches it separately
# (CACHE_TTL["bls_cpi"], ~15 min) so it can't blow through that limit.
# Returns None on any failure so the caller just leaves Nasdaq's (possibly
# blank) actual untouched rather than breaking the calendar endpoint.
# ---------------------------------------------------------------------------

# Inflation rows we can backfill from BLS, grouped by release family so each
# family's period is checked against its own release date. YoY uses the
# not-seasonally-adjusted index, MoM the seasonally adjusted one, which is how
# both releases are quoted.
#
# PPI added 2026-10-15 after Billy flagged that a PPI print sat with empty
# Actuals for ~30 minutes: the July backfill only ever covered CPI, so PPI had
# no fallback at all and waited on Nasdaq.
BLS_INFLATION_SERIES = {
    "cpi": {
        "CPI (YoY)": "CUUR0000SA0",
        "CPI (MoM)": "CUSR0000SA0",
        "Core CPI (YoY)": "CUUR0000SA0L1E",
        "Core CPI (MoM)": "CUSR0000SA0L1E",
    },
    "ppi": {
        "PPI (YoY)": "WPUFD4",
        "PPI (MoM)": "WPSFD4",
        "Core PPI (YoY)": "WPUFD49116",
        "Core PPI (MoM)": "WPSFD49116",
    },
}


BLS_V2_URL = "https://api.bls.gov/publicAPI/v2/timeseries/data/"


def _bls_monthly(rows):
    """Monthly observations only, newest first.

    BLS mixes an annual-average row into the same series, period "M13",
    periodName "Annual". A plain startswith("M") test keeps it, and because
    "M13" sorts above "M12" it then gets read as the newest month - which
    turned a +1.4% MoM into +566% in testing. Only M01-M12 are real months.
    """
    out = []
    for r in rows:
        period = r.get("period", "")
        if len(period) != 3 or period[0] != "M" or not period[1:].isdigit():
            continue
        if not 1 <= int(period[1:]) <= 12:
            continue
        if r.get("value") in (None, "", "-"):
            continue
        out.append(r)
    out.sort(key=lambda r: (int(r["year"]), int(r["period"][1:])), reverse=True)
    return out


def _bls_pct(rows, title):
    """(pct_change, period_label) for one series' rows, newest first."""
    rows = _bls_monthly(rows)
    if not rows:
        return None, None
    latest = rows[0]
    label = f"{latest.get('periodName', '')} {latest['year']}"
    if title.endswith("(YoY)"):
        prior = next((r for r in rows
                      if int(r["year"]) == int(latest["year"]) - 1
                      and r["period"] == latest["period"]), None)
    else:
        prior = rows[1] if len(rows) > 1 else None
    if prior is None:
        return None, label
    latest_val, prior_val = float(latest["value"]), float(prior["value"])
    if prior_val == 0:
        return None, label
    pct = round((latest_val - prior_val) / prior_val * 100, 1)
    if pct == 0:
        pct = 0.0  # avoid "-0.0%" from tiny negative values rounding to zero
    return f"{pct:+.1f}%", label


def fetch_bls_inflation_actuals(timeout=15):
    """
    {"cpi": {"CPI (MoM)": "+0.6%", ..., "period": "September 2026"},
     "ppi": {...}} computed from BLS's public API, or None if anything fails
    (network, rate limit, unexpected shape) - callers treat None as "no
    fallback available" and leave Nasdaq's value alone.

    REWRITTEN 2026-10-14/15: this used to make FOUR v1 GETs per refresh (CPI
    only). At a 15 minute TTL that is 384 requests/day against BLS's
    unregistered limit of 25/day/IP, so the quota died ~90 minutes after boot
    and the fallback was dead exactly when a release needed it. Now one v2
    POST carries every series for both releases, and callers only invoke it
    while a print is actually outstanding.
    """
    try:
        this_year = _dt.now().year
        wanted = {title: sid for fam in BLS_INFLATION_SERIES.values() for title, sid in fam.items()}
        payload = {
            "seriesid": sorted(set(wanted.values())),
            "startyear": str(this_year - 1),
            "endyear": str(this_year),
        }
        resp = _session.post(BLS_V2_URL, json=payload, timeout=timeout)
        if resp.status_code != 200:
            return None
        body = resp.json()
        if body.get("status") != "REQUEST_SUCCEEDED":
            return None
        by_id = {s.get("seriesID"): s.get("data", []) for s in body.get("Results", {}).get("series", [])}

        out = {}
        for family, titles in BLS_INFLATION_SERIES.items():
            fam_out = {}
            period_label = None
            for title, series_id in titles.items():
                pct, label = _bls_pct(by_id.get(series_id, []), title)
                if pct is None:
                    fam_out = {}
                    break
                fam_out[title] = pct
                period_label = label or period_label
            if fam_out:
                fam_out["period"] = period_label
                out[family] = fam_out
        return out or None
    except Exception:
        return None


_MONTH_NUMBERS = {
    "january": 1, "february": 2, "march": 3, "april": 4, "may": 5, "june": 6,
    "july": 7, "august": 8, "september": 9, "october": 10, "november": 11, "december": 12,
}


def _parse_bls_period(label):
    """'August 2026' -> (2026, 8). None if it doesn't parse."""
    try:
        name, year = (label or "").strip().split()
        return int(year), _MONTH_NUMBERS[name.lower()]
    except Exception:
        return None


def _reference_month_for_release(date_str):
    """CPI for month M is released in month M+1, so a release dated
    2026-10-15 reports September 2026. Returns (year, month) or None."""
    try:
        d = _dt.strptime(date_str[:10], "%Y-%m-%d")
    except Exception:
        return None
    return (d.year - 1, 12) if d.month == 1 else (d.year, d.month - 1)


_INFLATION_TITLE_FAMILY = {title: fam for fam, titles in BLS_INFLATION_SERIES.items() for title in titles}


# CPI and PPI are both released at 8:30 a.m. ET. The backfill window closes
# at 11:00 so a release that neither BLS nor Nasdaq ever fills can't keep
# retrying all day.
_BLS_WINDOW_ET = ((8, 28), (11, 0))


def inflation_backfill_due(rows, default_date=None, now=None):
    """
    True only when a US CPI/PPI Actual is outstanding for a release that has
    ALREADY happened TODAY, inside the backfill window above.

    The date and time checks are not cosmetic - they are what keeps the
    fallback alive. A naive "is any inflation Actual blank" gate looks
    equivalent but is not, because /api/calendar also feeds BLS the whole
    current week: a Thursday CPI row sits blank from Monday 00:00, so the
    gate would stand open for ~3 days and burn BLS's 25 requests/day/IP
    allowance long before the print it exists to catch. Pre-release calls
    are useless anyway - BLS has no more data than Nasdaq does.
    """
    now = now or _dt.now(_ET_ZONE)
    (open_h, open_m), (close_h, close_m) = _BLS_WINDOW_ET
    minutes = now.hour * 60 + now.minute
    if not (open_h * 60 + open_m) <= minutes < (close_h * 60 + close_m):
        return False
    today = now.date().isoformat()
    for row in rows or []:
        if row.get("country") != "United States":
            continue
        if (row.get("eventName") or "").strip() not in _INFLATION_TITLE_FAMILY:
            continue
        if (row.get("actual") or "").strip() not in ("", "&nbsp;"):
            continue
        if ((row.get("date") or default_date or "")[:10]) == today:
            return True
    return False


def patch_inflation_actuals_with_bls(rows, bls_data, default_date=None):
    """
    Fills blank US CPI/PPI Actuals from BLS's own data, so a print shows up
    within minutes instead of waiting on Nasdaq (which can lag ~30 minutes).
    Only the headline MoM/YoY rows produced by tag_cpi_period() are touched.

    Two guards, both learned the hard way:

    1. PERIOD MATCH (2026-10-14). This used to patch any blank row with BLS's
       most recently published month, so an upcoming release showed the
       PREVIOUS month's print as its "Actual". The BLS period must equal the
       month that row's release reports (the month before the release date).

    2. PROVISIONAL (2026-10-15). A value computed from BLS's current index can
       differ slightly from the figure as reported on release day, because the
       seasonally adjusted index gets revised - September 2026 core PPI was
       reported +0.7% but recomputes to +0.5% against the revised August
       index. So anything filled here is marked actual_source="bls" for the UI
       to flag, and because Nasdaq's rows are refetched every refresh, the
       official figure overwrites it as soon as Nasdaq publishes.
    """
    if not bls_data:
        return rows
    for row in rows:
        if row.get("country") != "United States":
            continue
        title = (row.get("eventName") or "").strip()
        family = _INFLATION_TITLE_FAMILY.get(title)
        if not family:
            continue
        fam_data = bls_data.get(family)
        if not fam_data or title not in fam_data:
            continue
        if (row.get("actual") or "").strip() not in ("", "&nbsp;"):
            continue  # Nasdaq has the official figure - always prefer it
        bls_period = _parse_bls_period(fam_data.get("period"))
        expected = _reference_month_for_release(row.get("date") or default_date or "")
        if not bls_period or expected is None or expected != bls_period:
            continue
        row["actual"] = fam_data[title]
        row["actual_source"] = "bls"
        row["actual_period"] = fam_data.get("period")
    return rows


# ---------------------------------------------------------------------------
# FOMC meeting schedule - hardcoded from federalreserve.gov/monetarypolicy/
# fomccalendars.htm (published a year in advance, doesn't move). Update this
# list every December/January when the Fed posts next year's dates.
# ---------------------------------------------------------------------------

FOMC_MEETINGS_2026 = [
    ("2026-01-27", "2026-01-28"),
    ("2026-03-17", "2026-03-18"),
    ("2026-04-28", "2026-04-29"),
    ("2026-06-16", "2026-06-17"),
    ("2026-07-28", "2026-07-29"),
    ("2026-09-15", "2026-09-16"),
    ("2026-10-27", "2026-10-28"),
    ("2026-12-08", "2026-12-09"),
]


def get_fomc_status():
    today = _dt.now().date()
    for start_s, end_s in FOMC_MEETINGS_2026:
        end = _dt.strptime(end_s, "%Y-%m-%d").date()
        if end >= today:
            start = _dt.strptime(start_s, "%Y-%m-%d").date()
            return {
                "next_start": start_s,
                "next_end": end_s,
                "days_until": max((start - today).days, 0),
                "in_progress": start <= today <= end,
            }
    return {"next_start": None, "next_end": None, "days_until": None, "in_progress": False}


# ---------------------------------------------------------------------------
# Watchlist ticker <-> CIK map (SEC's free company_tickers.json), used to
# flag which filings / insider filings touch a name on the Coinfish
# watchlist so those panels can be filtered instead of showing the whole
# market. Cached for hours since the mapping barely changes.
# ---------------------------------------------------------------------------

_cik_map_cache = {"data": None, "ts": 0.0}
CIK_MAP_TTL = 6 * 3600


def get_watchlist_cik_map(watchlist, timeout=15):
    now = time.time()
    if _cik_map_cache["data"] is not None and (now - _cik_map_cache["ts"]) < CIK_MAP_TTL:
        return _cik_map_cache["data"]
    try:
        resp = _session.get("https://www.sec.gov/files/company_tickers.json", headers=SEC_HEADERS, timeout=timeout)
        data = resp.json()
        full_map = {}
        for v in data.values():
            full_map[v["ticker"].upper()] = str(v["cik_str"]).zfill(10)
        cik_to_ticker = {full_map[t]: t for t in watchlist if t in full_map}
        _cik_map_cache["data"] = cik_to_ticker
        _cik_map_cache["ts"] = now
        return cik_to_ticker
    except Exception:
        return _cik_map_cache["data"] or {}


_CIK_RE = re.compile(r"CIK\s*(\d{10})")


def annotate_filings_watchlist(rows, watchlist):
    cik_to_ticker = get_watchlist_cik_map(watchlist)
    for row in rows:
        cik = (row.get("cik") or "").zfill(10) if row.get("cik") else None
        ticker = cik_to_ticker.get(cik) if cik else None
        row["watchlist_ticker"] = ticker
        row["in_watchlist"] = ticker is not None
    return rows


def annotate_form4_watchlist(rows, watchlist):
    cik_to_ticker = get_watchlist_cik_map(watchlist)
    for row in rows:
        matched = None
        for name in row.get("companies", []) or []:
            m = _CIK_RE.search(name)
            if m:
                ticker = cik_to_ticker.get(m.group(1).zfill(10))
                if ticker:
                    matched = ticker
                    break
        row["watchlist_ticker"] = matched
        row["in_watchlist"] = matched is not None
    return rows


# ---------------------------------------------------------------------------
# Earnings calendar (Nasdaq public endpoint, same pattern as dividends/IPO),
# filtered down to the Coinfish watchlist over the next N days.
# ---------------------------------------------------------------------------

def fetch_nasdaq_earnings_day(date_str, timeout=10):
    url = f"https://api.nasdaq.com/api/calendar/earnings?date={date_str}"
    try:
        resp = _nasdaq_get(url, timeout=timeout)
        if resp.status_code != 200:
            return [], f"Nasdaq earnings HTTP {resp.status_code}"
        data = resp.json()
        rows = (data.get("data") or {}).get("rows") or []
        for r in rows:
            r["date"] = date_str
        return rows, None
    except Exception as exc:
        return [], f"Nasdaq earnings ({date_str}): {exc}"


def fetch_watchlist_earnings(watchlist, days_ahead=14, max_workers=8):
    watch_set = set(watchlist)
    today = _dt.now().date()
    dates = [(today + _timedelta(days=i)).strftime("%Y-%m-%d") for i in range(days_ahead)]

    out = []
    errors = []
    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        futures = {ex.submit(fetch_nasdaq_earnings_day, d): d for d in dates}
        for fut in as_completed(futures):
            rows, err = fut.result()
            if err:
                errors.append(err)
                continue
            for r in rows:
                if r.get("symbol") in watch_set:
                    out.append(r)

    out.sort(key=lambda r: (r.get("date") or "", r.get("symbol") or ""))
    return out, errors


# ---------------------------------------------------------------------------
# Weekly economic calendar - sourced directly from the ForexFactory weekly
# feed (it already spans Mon-Sun so no per-day looping needed), sorted by
# date then importance. Complements the Nasdaq-sourced "today" view.
# ---------------------------------------------------------------------------

def fetch_econ_week_range(countries_nasdaq, week_offset=0, timeout=10):
    """
    Builds a Nasdaq-sourced economic calendar for one calendar week (Mon-Sun),
    offset by `week_offset` weeks from the current week (0 = this week,
    1 = next week). Looped over Nasdaq's per-day economicevents endpoint -
    the same one already used for "Today" - including the same +1 day
    compensation for its confirmed date-bucketing quirk (see
    fetch_nasdaq_economic_events for the full writeup).

    Originally "This Week" came from ForexFactory's free feed instead, but
    that feed never carries post-release Actual values (confirmed: its XML
    has no <actual> element at all, see fetch_ff_calendar's docstring) -
    Billy wants to see Actual vs Previous vs Forecast for events that
    already released earlier in the week, so both "This Week" and "Next
    Week" now share this one Nasdaq-backed function instead. ForexFactory's
    feed (fetch_ff_calendar/get_econ_week below) is kept around only for
    annotate_economic_importance's editorial High/Medium/Low cross-match
    against "Today".

    Each Nasdaq row has no date field of its own (just a "gmt" time), so the
    real calendar date is attached manually per the bucket requested.
    Importance is keyword-heuristic only (not ForexFactory-matched like
    "Today" is) since FF's editorial ratings are keyed by title text, not a
    stable ID, and matching a full week reliably isn't worth the fragility -
    same heuristic used as the fallback everywhere else.
    """
    today = _dt.now().date()
    monday_this_week = today - _timedelta(days=today.weekday())
    target_monday = monday_this_week + _timedelta(weeks=week_offset)
    target_dates = [target_monday + _timedelta(days=i) for i in range(7)]

    out = []
    errors = []

    def _one(d):
        real_date_str = d.strftime("%Y-%m-%d")
        nasdaq_date_str = (d + _timedelta(days=1)).strftime("%Y-%m-%d")
        rows, err = fetch_nasdaq_economic_events(nasdaq_date_str, timeout=timeout)
        if err:
            return [], err
        kept = []
        for row in rows:
            if row.get("country") not in countries_nasdaq:
                continue
            tag_cpi_period(row)
            row["date"] = real_date_str
            row["importance"] = _keyword_importance(row.get("eventName"))
            row["importance_source"] = "heuristic"
            edu = build_econ_education(row.get("eventName"), row.get("description"))
            row["edu_what"] = edu["what"]
            row["edu_trade"] = edu["trade"]
            kept.append(row)
        return kept, None

    with ThreadPoolExecutor(max_workers=7) as ex:
        futures = {ex.submit(_one, d): d for d in target_dates}
        for fut in as_completed(futures):
            rows, err = fut.result()
            out.extend(rows)
            if err:
                errors.append(err)

    impact_rank = {"High": 0, "Medium": 1, "Low": 2}
    out.sort(key=lambda r: (r.get("date") or "", impact_rank.get(r.get("importance"), 3), r.get("gmt") or ""))
    return out, ("; ".join(errors) if errors else None)


def fetch_econ_this_week(countries_nasdaq, timeout=10):
    return fetch_econ_week_range(countries_nasdaq, week_offset=0, timeout=timeout)


def fetch_econ_next_week(countries_nasdaq, timeout=10):
    return fetch_econ_week_range(countries_nasdaq, week_offset=1, timeout=timeout)


def get_econ_week(currencies=None):
    events, err = fetch_ff_calendar()
    if currencies:
        events = [e for e in events if e.get("country") in currencies]

    impact_rank = {"High": 0, "Medium": 1, "Low": 2}

    def _sort_key(e):
        try:
            d = _dt.strptime(e.get("date") or "", "%m-%d-%Y")
        except Exception:
            d = _dt.max
        return (d, impact_rank.get(e.get("impact"), 3))

    events.sort(key=_sort_key)

    for e in events:
        edu = build_econ_education(e.get("title"))
        e["edu_what"] = edu["what"]
        e["edu_trade"] = edu["trade"]

    return events, err
