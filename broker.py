"""Paper trading broker: fake money, real (delayed) prices. Never touches a real broker.

Run:  python3 broker.py      -> http://localhost:8765
API:  GET  /api/portfolio
      POST /api/orders  {"symbol":"MBX","side":"BUY|SELL","qty":10,"type":"MARKET|LIMIT|STOP","price":62}
      POST /api/orders/<id>/cancel
"""
import json, threading, time, urllib.request, uuid, datetime
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from pathlib import Path

HERE = Path(__file__).parent
LEDGER = HERE / "ledger.json"
POLL_SECONDS = 60
LOCK = threading.Lock()


def now():
    return datetime.datetime.now().isoformat(timespec="seconds")


def load():
    if LEDGER.exists():
        return json.loads(LEDGER.read_text())
    # Seed: ₹2L at assumed ₹90/$ ; 28 MBX bought at $77.20 on 9 Dec 2026.
    return {
        "start_cash": 2222.22, "cash": 60.62, "fx_inr": 90.0,
        "positions": {"MBX": {"qty": 28, "avg": 77.20}},
        "orders": [{"id": "seed-buy", "symbol": "MBX", "side": "BUY", "qty": 28, "type": "MARKET",
                    "status": "FILLED", "fill_price": 77.20, "created": "2026-12-09T21:34:49", "filled": "2026-12-09T21:34:49"},
                   {"id": "risk-stop", "symbol": "MBX", "side": "SELL", "qty": 28, "type": "STOP", "price": 62.0,
                    "status": "OPEN", "created": now()}],
        "prices": {}, "history": [], "log": ["Seeded paper account: 28 MBX @ $77.20, stop-loss $62."],
    }


STATE = load()


def save():
    LEDGER.write_text(json.dumps(STATE, indent=1))


def quote(symbol):
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}?interval=1m&range=1d"
    req = urllib.request.Request(url, headers={"User-Agent": "paper-trader/1.0"})
    with urllib.request.urlopen(req, timeout=10) as r:
        meta = json.load(r)["chart"]["result"][0]["meta"]
    return float(meta["regularMarketPrice"])


def fill(o, price):
    cost = price * o["qty"]
    pos = STATE["positions"].get(o["symbol"], {"qty": 0, "avg": 0.0})
    if o["side"] == "BUY":
        if cost > STATE["cash"]:
            o["status"], o["reason"] = "REJECTED", "insufficient cash"
            return
        STATE["cash"] -= cost
        pos["avg"] = (pos["avg"] * pos["qty"] + cost) / (pos["qty"] + o["qty"])
        pos["qty"] += o["qty"]
    else:
        if o["qty"] > pos["qty"]:
            o["status"], o["reason"] = "REJECTED", "not enough shares"
            return
        STATE["cash"] += cost
        pos["qty"] -= o["qty"]
    if pos["qty"]:
        STATE["positions"][o["symbol"]] = pos
    else:
        STATE["positions"].pop(o["symbol"], None)
    o.update(status="FILLED", fill_price=round(price, 4), filled=now())
    STATE["log"].append(f"{now()} FILLED {o['side']} {o['qty']} {o['symbol']} @ ${price:.2f} ({o['type']})")


def triggered(o, p):
    if o["type"] == "MARKET":
        return True
    if o["type"] == "LIMIT":
        return p <= o["price"] if o["side"] == "BUY" else p >= o["price"]
    if o["type"] == "STOP":
        return p >= o["price"] if o["side"] == "BUY" else p <= o["price"]
    return False


def match():
    for o in STATE["orders"]:
        p = STATE["prices"].get(o["symbol"])
        if o["status"] == "OPEN" and p and triggered(o, p):
            fill(o, p)


def equity():
    return STATE["cash"] + sum(v["qty"] * STATE["prices"].get(s, v["avg"]) for s, v in STATE["positions"].items())


def tick():
    symbols = set(STATE["positions"]) | {o["symbol"] for o in STATE["orders"] if o["status"] == "OPEN"}
    for s in symbols:
        try:
            STATE["prices"][s] = quote(s)
        except Exception as e:  # keep last price; log once per tick
            STATE["log"].append(f"{now()} price fetch failed for {s}: {e}")
    match()
    STATE["history"].append({"t": now(), "equity": round(equity(), 2)})
    STATE["history"] = STATE["history"][-2000:]
    STATE["log"] = STATE["log"][-200:]
    save()


def loop():
    while True:
        with LOCK:
            tick()
        time.sleep(POLL_SECONDS)


def place(body):
    side, typ = body["side"].upper(), body.get("type", "MARKET").upper()
    qty = int(body["qty"])
    assert side in ("BUY", "SELL") and typ in ("MARKET", "LIMIT", "STOP") and qty > 0, "bad order"
    o = {"id": uuid.uuid4().hex[:8], "symbol": body["symbol"].upper(), "side": side, "qty": qty,
         "type": typ, "status": "OPEN", "created": now()}
    if typ != "MARKET":
        o["price"] = float(body["price"])
    STATE["orders"].append(o)
    if o["symbol"] not in STATE["prices"]:
        STATE["prices"][o["symbol"]] = quote(o["symbol"])
    match()
    save()
    return o


def snapshot():
    p = STATE["prices"]
    pos = [{"symbol": s, "qty": v["qty"], "avg": v["avg"], "price": p.get(s),
            "pnl": round((p.get(s, v["avg"]) - v["avg"]) * v["qty"], 2)} for s, v in STATE["positions"].items()]
    eq = equity()
    return {"cash": round(STATE["cash"], 2), "equity": round(eq, 2), "start": STATE["start_cash"],
            "pnl": round(eq - STATE["start_cash"], 2), "fx_inr": STATE["fx_inr"], "positions": pos,
            "orders": STATE["orders"][-50:][::-1], "history": STATE["history"], "log": STATE["log"][-30:][::-1]}


class H(BaseHTTPRequestHandler):
    def _send(self, code, body, ctype="application/json"):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/api/portfolio":
            with LOCK:
                return self._send(200, snapshot())
        self._send(200, (HERE / "index.html").read_bytes(), "text/html; charset=utf-8")

    def do_POST(self):
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
            with LOCK:
                if self.path == "/api/orders":
                    return self._send(200, place(body))
                parts = self.path.strip("/").split("/")
                if len(parts) == 4 and parts[3] == "cancel":
                    for o in STATE["orders"]:
                        if o["id"] == parts[2] and o["status"] == "OPEN":
                            o["status"] = "CANCELLED"
                            save()
                            return self._send(200, o)
            self._send(404, {"error": "not found"})
        except Exception as e:
            self._send(400, {"error": str(e)})

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    threading.Thread(target=loop, daemon=True).start()
    print("Paper broker on http://localhost:8765 (fake money only)")
    ThreadingHTTPServer(("127.0.0.1", 8765), H).serve_forever()
