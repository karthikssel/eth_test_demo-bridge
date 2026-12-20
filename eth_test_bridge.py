import asyncio
import hashlib
import hmac
import json
import os
import time
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request
import httpx

app = FastAPI(title="eth_test_demo Bridge")

DEMO_BASE = "https://api-demo.bybit.com"
DEFAULT_WEBHOOK_SECRET = "a810db9b69ca0761a9eb77b043946e24"
DEFAULT_SYMBOL = "ETHUSDT"
DEFAULT_QTY = os.environ.get("ETH_DEMO_QTY", "0.01").strip() or "0.01"
MAX_TRADES = int(os.environ.get("ETH_TEST_MAX_TRADES", "5"))
TP_PCT = float(os.environ.get("ETH_TEST_TP_PCT", "0.2"))
SL_PCT = float(os.environ.get("ETH_TEST_SL_PCT", "0.5"))
INTERVAL_SEC = int(os.environ.get("ETH_TEST_INTERVAL_SEC", "60"))

SEEN_SIGNALS: set[str] = set()
EXECUTED_COUNT: int = 0
RUN_LOCK = asyncio.Lock()
RUN_STATUS: dict[str, Any] = {
    "state": "idle",
    "started_at": None,
    "completed_at": None,
    "interval_sec": INTERVAL_SEC,
    "attempts": [],
}


def get_required_env(name: str) -> str:
    val = os.environ.get(name, "").strip()
    if not val:
        raise HTTPException(status_code=500, detail=f"Missing env var: {name}")
    return val


def sign_v5(api_key: str, api_secret: str, ts: str, recv_window: str, payload: str) -> str:
    raw = f"{ts}{api_key}{recv_window}{payload}"
    return hmac.new(api_secret.encode("utf-8"), raw.encode("utf-8"), hashlib.sha256).hexdigest()


def auth_headers(payload: str) -> dict[str, str]:
    api_key = get_required_env("ETH_DEMO_API_KEY")
    api_secret = get_required_env("ETH_DEMO_API_SECRET")
    ts = str(int(time.time() * 1000))
    recv_window = "5000"
    return {
        "X-BAPI-API-KEY": api_key,
        "X-BAPI-TIMESTAMP": ts,
        "X-BAPI-RECV-WINDOW": recv_window,
        "X-BAPI-SIGN": sign_v5(api_key, api_secret, ts, recv_window, payload),
        "Content-Type": "application/json",
    }


def normalize_symbol(raw_symbol: str | None) -> str:
    sym = (raw_symbol or DEFAULT_SYMBOL).strip().upper()
    if sym.endswith(".P"):
        sym = sym[:-2]
    return sym or DEFAULT_SYMBOL


def verify_secret(secret: str | None) -> None:
    expected = os.environ.get("ETH_DEMO_WEBHOOK_SECRET", DEFAULT_WEBHOOK_SECRET).strip()
    if not hmac.compare_digest(str(secret or "").strip(), expected):
        raise HTTPException(status_code=401, detail="Invalid secret")


async def fetch_live_price(client: httpx.AsyncClient, symbol: str) -> float:
    resp = await client.get(
        f"{DEMO_BASE}/v5/market/tickers",
        params={"category": "linear", "symbol": symbol},
    )
    resp.raise_for_status()
    data = resp.json()
    if data.get("retCode") != 0:
        raise RuntimeError(f"Ticker error: {data}")
    items = (data.get("result") or {}).get("list") or []
    if not items:
        raise RuntimeError(f"No ticker data for {symbol}")
    return float(items[0]["lastPrice"])


async def place_market_sell(
    client: httpx.AsyncClient,
    symbol: str,
    qty: str,
    tp_price: str,
    sl_price: str,
    order_link_id: str,
) -> dict[str, Any]:
    order_payload = {
        "category": "linear",
        "symbol": symbol,
        "side": "Sell",
        "orderType": "Market",
        "qty": qty,
        "takeProfit": tp_price,
        "stopLoss": sl_price,
        "timeInForce": "IOC",
        "orderLinkId": order_link_id[:36],
    }
    body = json.dumps(order_payload, separators=(",", ":"))
    resp = await client.post(
        f"{DEMO_BASE}/v5/order/create",
        content=body,
        headers=auth_headers(body),
    )
    return resp.json()


async def _batch_worker(symbol: str, qty: str, count: int, interval_sec: int) -> None:
    global EXECUTED_COUNT
    async with RUN_LOCK:
        RUN_STATUS["state"] = "running"
        RUN_STATUS["started_at"] = int(time.time())
        RUN_STATUS["completed_at"] = None
        RUN_STATUS["interval_sec"] = interval_sec
        RUN_STATUS["attempts"] = []

        try:
            async with httpx.AsyncClient(timeout=15) as client:
                for idx in range(1, count + 1):
                    if EXECUTED_COUNT >= MAX_TRADES:
                        RUN_STATUS["attempts"].append(
                            {"step": idx, "status": "limit_reached", "executed_count": EXECUTED_COUNT}
                        )
                        break

                    price = await fetch_live_price(client, symbol)
                    tp_price = f"{price * (1.0 - TP_PCT / 100.0):.2f}"
                    sl_price = f"{price * (1.0 + SL_PCT / 100.0):.2f}"
                    link_id = f"eth5_{int(time.time())}_{idx}"

                    bybit_resp = await place_market_sell(
                        client=client,
                        symbol=symbol,
                        qty=qty,
                        tp_price=tp_price,
                        sl_price=sl_price,
                        order_link_id=link_id,
                    )
                    ok = bybit_resp.get("retCode") == 0
                    if ok:
                        EXECUTED_COUNT += 1

                    RUN_STATUS["attempts"].append(
                        {
                            "step": idx,
                            "price": price,
                            "tp": tp_price,
                            "sl": sl_price,
                            "ok": ok,
                            "bybit": bybit_resp,
                        }
                    )

                    if idx < count and EXECUTED_COUNT < MAX_TRADES:
                        await asyncio.sleep(interval_sec)

            RUN_STATUS["state"] = "completed"
        except Exception as exc:
            RUN_STATUS["state"] = "failed"
            RUN_STATUS["attempts"].append({"error": str(exc)})
        finally:
            RUN_STATUS["completed_at"] = int(time.time())


@app.get("/")
def health():
    return {
        "status": "ok",
        "service": "eth_test_demo",
        "executed_count": EXECUTED_COUNT,
        "max_trades": MAX_TRADES,
        "batch_run": RUN_STATUS,
    }


@app.post("/webhook/eth_test_demo")
async def webhook_eth_test_demo(req: Request):
    global EXECUTED_COUNT

    try:
        data = await req.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON payload")

    verify_secret(data.get("secret"))

    if data.get("event") != "trigger":
        return {"status": "ignored", "event": data.get("event")}

    if EXECUTED_COUNT >= MAX_TRADES:
        return {"status": "limit_reached", "executed_count": EXECUTED_COUNT, "max_trades": MAX_TRADES}

    signal_id = data.get("signal_id")
    if signal_id and signal_id in SEEN_SIGNALS:
        return {"status": "duplicate_ignored", "signal_id": signal_id}
    if signal_id:
        SEEN_SIGNALS.add(signal_id)

    symbol = normalize_symbol(data.get("symbol"))
    qty = str(data.get("qty", DEFAULT_QTY))
    tp_val = data.get("tp")
    sl_val = data.get("sl")

    async with httpx.AsyncClient(timeout=15) as client:
        if tp_val is None or sl_val is None:
            price = await fetch_live_price(client, symbol)
            tp_price = f"{price * (1.0 - TP_PCT / 100.0):.2f}" if tp_val is None else str(tp_val)
            sl_price = f"{price * (1.0 + SL_PCT / 100.0):.2f}" if sl_val is None else str(sl_val)
        else:
            tp_price = str(tp_val)
            sl_price = str(sl_val)

        link_id = str(signal_id or f"wh_{int(time.time() * 1000)}")
        result = await place_market_sell(client, symbol, qty, tp_price, sl_price, link_id)

    if result.get("retCode") == 0:
        EXECUTED_COUNT += 1

    return {"executed_count": EXECUTED_COUNT, "max_trades": MAX_TRADES, "bybit": result}


@app.post("/run-5-tests")
async def run_5_tests(
    req: Request,
    secret: str | None = Query(default=None),
    symbol: str | None = Query(default=None),
    qty: str | None = Query(default=None),
    interval_sec: int = Query(default=INTERVAL_SEC, ge=1, le=3600),
):
    body_secret = None
    body_symbol = None
    body_qty = None
    if req.headers.get("content-type", "").startswith("application/json"):
        try:
            body = await req.json()
            body_secret = body.get("secret")
            body_symbol = body.get("symbol")
            body_qty = body.get("qty")
        except Exception:
            pass

    verify_secret(body_secret or secret)

    if RUN_LOCK.locked():
        return {"status": "already_running", "batch_run": RUN_STATUS}

    remaining = MAX_TRADES - EXECUTED_COUNT
    if remaining <= 0:
        return {"status": "limit_reached", "executed_count": EXECUTED_COUNT, "max_trades": MAX_TRADES}

    target_symbol = normalize_symbol(body_symbol or symbol)
    target_qty = str(body_qty or qty or DEFAULT_QTY)
    count = min(5, remaining)

    asyncio.create_task(_batch_worker(target_symbol, target_qty, count, interval_sec))
    return {
        "status": "started",
        "service": "eth_test_demo",
        "symbol": target_symbol,
        "qty": target_qty,
        "scheduled_trades": count,
        "interval_sec": interval_sec,
    }


@app.get("/pnl")
async def pnl(symbol: str = Query(default=DEFAULT_SYMBOL), limit: int = Query(default=50, ge=1, le=200)):
    sym = normalize_symbol(symbol)
    query_str = f"category=linear&symbol={sym}&limit={limit}"
    api_key = get_required_env("ETH_DEMO_API_KEY")
    api_secret = get_required_env("ETH_DEMO_API_SECRET")
    ts = str(int(time.time() * 1000))
    recv_window = "5000"
    sig = sign_v5(api_key, api_secret, ts, recv_window, query_str)
    headers = {
        "X-BAPI-API-KEY": api_key,
        "X-BAPI-TIMESTAMP": ts,
        "X-BAPI-RECV-WINDOW": recv_window,
        "X-BAPI-SIGN": sig,
    }

    async with httpx.AsyncClient(timeout=15) as client:
        resp = await client.get(f"{DEMO_BASE}/v5/position/closed-pnl?{query_str}", headers=headers)
    payload = resp.json()

    if payload.get("retCode") != 0:
        return {"source": "eth_test_demo", "symbol": sym, "bybit_error": payload}

    records = (payload.get("result") or {}).get("list") or []
    total_realized_pnl = sum(float(r.get("closedPnl", 0.0) or 0.0) for r in records)
    return {
        "source": "eth_test_demo",
        "symbol": sym,
        "closed_trades": len(records),
        "total_realized_pnl": round(total_realized_pnl, 6),
        "records": records,
    }


@app.post("/reset-count")
def reset_count(secret: str | None = Query(default=None)):
    verify_secret(secret)
    global EXECUTED_COUNT
    EXECUTED_COUNT = 0
    SEEN_SIGNALS.clear()
    RUN_STATUS["state"] = "idle"
    RUN_STATUS["attempts"] = []
    return {"status": "reset", "executed_count": EXECUTED_COUNT}
