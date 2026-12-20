import hashlib
import hmac
import json
import os
import time
from fastapi import FastAPI, HTTPException, Request
import httpx

app = FastAPI(title="ETHUSDT Test Sell x5 Bridge")

DEMO_BASE = "https://api-demo.bybit.com"
DEFAULT_WEBHOOK_SECRET = "a810db9b69ca0761a9eb77b043946e24"
MAX_TRADES = int(os.environ.get("ETH_TEST_MAX_TRADES", "5"))

SEEN_SIGNALS: set[str] = set()
EXECUTED_COUNT: int = 0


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


@app.get("/")
def health():
    return {
        "status": "ok",
        "service": "eth_test_demo",
        "executed_count": EXECUTED_COUNT,
        "max_trades": MAX_TRADES,
    }


@app.post("/webhook/eth_test_demo")
async def webhook_eth_test(req: Request):
    global EXECUTED_COUNT

    try:
        data = await req.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON payload")

    expected = os.environ.get("ETH_DEMO_WEBHOOK_SECRET", DEFAULT_WEBHOOK_SECRET).strip()
    if not hmac.compare_digest(str(data.get("secret", "")).strip(), expected):
        raise HTTPException(status_code=401, detail="Invalid webhook secret")

    if data.get("event") != "trigger":
        return {"status": "ignored", "event": data.get("event")}

    if EXECUTED_COUNT >= MAX_TRADES:
        return {"status": "limit_reached", "executed_count": EXECUTED_COUNT, "max_trades": MAX_TRADES}

    signal_id = data.get("signal_id")
    if signal_id and signal_id in SEEN_SIGNALS:
        return {"status": "duplicate_ignored", "signal_id": signal_id}
    if signal_id:
        SEEN_SIGNALS.add(signal_id)

    order_payload = {
        "category": "linear",
        "symbol": str(data.get("symbol", "ETHUSDT")).replace(".P", ""),
        "side": "Sell",
        "orderType": "Market",
        "qty": str(data.get("qty", "0.01")),
        "takeProfit": str(data["tp"]),
        "stopLoss": str(data["sl"]),
        "timeInForce": "IOC",
    }
    body = json.dumps(order_payload, separators=(",", ":"))

    async with httpx.AsyncClient(timeout=15) as client:
        resp = await client.post(
            f"{DEMO_BASE}/v5/order/create",
            content=body,
            headers=auth_headers(body),
        )

    result = resp.json()
    if result.get("retCode") == 0:
        EXECUTED_COUNT += 1

    return {"executed_count": EXECUTED_COUNT, "max_trades": MAX_TRADES, "bybit": result}


@app.post("/reset-count")
def reset_count():
    global EXECUTED_COUNT
    EXECUTED_COUNT = 0
    SEEN_SIGNALS.clear()
    return {"status": "reset", "executed_count": EXECUTED_COUNT}
