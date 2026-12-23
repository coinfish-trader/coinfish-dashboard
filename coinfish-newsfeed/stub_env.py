import sys, types
for name in ("feedparser", "yfinance", "trafilatura", "requests", "curl_cffi",
             "curl_cffi.requests", "trafilatura.settings"):
    sys.modules.setdefault(name, types.ModuleType(name))
sys.modules["requests"].Session = lambda *a, **k: types.SimpleNamespace(
    get=lambda *a, **k: None, post=lambda *a, **k: None, headers={}, mount=lambda *a, **k: None)
sys.modules["requests"].get = lambda *a, **k: None
sys.modules["requests"].exceptions = types.SimpleNamespace(RequestException=Exception)
# news_sources sizes the connection pool at import time (gthread workers).
_adapters = types.ModuleType("requests.adapters")
_adapters.HTTPAdapter = lambda *a, **k: object()
sys.modules["requests.adapters"] = _adapters
sys.modules["requests"].adapters = _adapters
sys.modules["curl_cffi"].requests = sys.modules["curl_cffi.requests"]
sys.modules["curl_cffi.requests"].get = lambda *a, **k: None
sys.modules["trafilatura"].extract = lambda *a, **k: None
sys.modules["trafilatura.settings"].use_config = lambda *a, **k: types.SimpleNamespace(set=lambda *a: None)
