import asyncio, json, os, time
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from typing import Any

import httpx
import websockets
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

DELTA_WS = "wss://public-socket.india.delta.exchange"
BLOCKMETRIC = "https://api.blockmetric.io/v1"

state: dict[str, Any] = {
    "symbol": "BTCUSD", "connected": False, "last_update": None,
    "price": None, "orderbook": {"bids": [], "asks": []},
    "cvd": 0.0, "buy_volume": 0.0, "sell_volume": 0.0,
    "footprint": {}, "candles": {"5m": [], "15m": [], "1h": []},
    "liquidation": None, "liquidation_status": "waiting",
    "signal": {"side": "WAIT", "score": 0, "reason": "Live data ka wait hai", "entry": None, "sl": None, "tp1": None, "tp2": None},
    "data_notes": [
        "Liquidity = Delta BTCUSD ke top 15 L2 levels; hidden orders include nahi hote.",
        "Liquidation map = Blockmetric tracked venues/positions; Delta account ka complete liquidation book nahi.",
        "CVD = Delta public trades ke buyer-role field se estimated aggressor direction."
    ]
}
clients: set[WebSocket] = set()
trade_window = deque(maxlen=5000)
candles = {k: deque(maxlen=300) for k in ("5m", "15m", "1h")}
footprint = defaultdict(lambda: {"buy": 0.0, "sell": 0.0})
last_liq_fetch = 0.0

def num(v, default=0.0):
    try: return float(v)
    except (TypeError, ValueError): return default

def calculate_signal():
    bids = state["orderbook"]["bids"][:15]
    asks = state["orderbook"]["asks"][:15]
    bid_usd = sum(num(p) * num(s) for p, s in bids)
    ask_usd = sum(num(p) * num(s) for p, s in asks)
    total = bid_usd + ask_usd
    imbalance = ((bid_usd - ask_usd) / total) if total else 0
    recent_buy = sum(x["buy"] for x in trade_window)
    recent_sell = sum(x["sell"] for x in trade_window)
    delta = recent_buy - recent_sell
    volume = recent_buy + recent_sell
    cvd_ratio = (delta / volume) if volume else 0
    price = state.get("price")
    score_buy = 0
    score_sell = 0
    if volume > 0:
        score_buy += 35 if cvd_ratio > 0.15 else (15 if cvd_ratio > 0.04 else 0)
        score_sell += 35 if cvd_ratio < -0.15 else (15 if cvd_ratio < -0.04 else 0)
    score_buy += 25 if imbalance > 0.12 else (10 if imbalance > 0.04 else 0)
    score_sell += 25 if imbalance < -0.12 else (10 if imbalance < -0.04 else 0)
    c5 = list(candles["5m"])
    if len(c5) >= 3:
        if c5[-1]["close"] > c5[-2]["close"] > c5[-3]["close"]: score_buy += 20
        if c5[-1]["close"] < c5[-2]["close"] < c5[-3]["close"]: score_sell += 20
    # A small confirmation bonus only; not a true SMC/absorption detector.
    if volume > 0 and abs(cvd_ratio) > 0.08: 
        if cvd_ratio > 0: score_buy += 10
        else: score_sell += 10
    best = max(score_buy, score_sell)
    side = "WAIT"
    reason = "Confluence 75 se kam ya data adhura hai"
    entry = sl = tp1 = tp2 = None
    if price and best >= 75 and abs(score_buy-score_sell) >= 20:
        side = "BUY" if score_buy > score_sell else "SELL"
        risk = max(price * 0.0015, 20)
        if side == "BUY":
            entry, sl, tp1, tp2 = price, price-risk, price+1.5*risk, price+2*risk
            reason = "Positive CVD + bid-side liquidity + rising 5m closes"
        else:
            entry, sl, tp1, tp2 = price, price+risk, price-1.5*risk, price-2*risk
            reason = "Negative CVD + ask-side liquidity + falling 5m closes"
    state["signal"] = {
        "side": side, "score": int(best), "buy_score": int(score_buy),
        "sell_score": int(score_sell), "reason": reason,
        "entry": round(entry, 2) if entry else None,
        "sl": round(sl, 2) if sl else None,
        "tp1": round(tp1, 2) if tp1 else None,
        "tp2": round(tp2, 2) if tp2 else None
    }

async def broadcast():
    payload = json.dumps(state, default=str)
    dead = []
    for ws in list(clients):
        try: await ws.send_text(payload)
        except Exception: dead.append(ws)
    for ws in dead: clients.discard(ws)

async def delta_feed():
    channels = [
        {"name": "ob_l2", "symbols": ["BTCUSD"]},
        {"name": "trades", "symbols": ["BTCUSD"]},
        {"name": "candlestick_5m", "symbols": ["BTCUSD"]},
        {"name": "candlestick_15m", "symbols": ["BTCUSD"]},
        {"name": "candlestick_1h", "symbols": ["BTCUSD"]}
    ]
    subscribe = {"type": "subscribe", "payload": {"channels": channels}}
    while True:
        try:
            async with websockets.connect(DELTA_WS, ping_interval=25, ping_timeout=10, close_timeout=5) as ws:
                await ws.send(json.dumps(subscribe))
                state["connected"] = True
                await broadcast()
                async for raw in ws:
                    try: msg = json.loads(raw)
                    except Exception: continue
                    typ = msg.get("type", "")
                    if typ == "ob_l2":
                        state["orderbook"] = {
                            "bids": msg.get("b", []), "asks": msg.get("a", [])
                        }
                        if msg.get("b"): state["price"] = num(msg["b"][0][0], state.get("price") or 0)
                    elif typ == "trades":
                        price, size = num(msg.get("p")), num(msg.get("s"))
                        # Delta's r is buyer_role: t=taker buyer (buy aggressor), m=maker buyer (sell aggressor).
                        buy, sell = (size, 0.0) if msg.get("r") == "t" else (0.0, size)
                        state["buy_volume"] += buy
                        state["sell_volume"] += sell
                        state["cvd"] += buy - sell
                        trade_window.append({"buy": buy, "sell": sell})
                        if price:
                            state["price"] = price
                            bucket = round(price / 10) * 10
                            footprint[bucket]["buy"] += buy
                            footprint[bucket]["sell"] += sell
                        state["footprint"] = {
                            str(k): {"buy": round(v["buy"], 3), "sell": round(v["sell"], 3),
                                     "delta": round(v["buy"]-v["sell"], 3)}
                            for k, v in sorted(footprint.items(), reverse=True)[:24]
                        }
                    elif typ.startswith("candlestick_"):
                        tf = typ.replace("candlestick_", "")
                        if tf in candles:
                            c = {
                                "time": int(num(msg.get("ts")) / 1_000_000),
                                "open": num(msg.get("o")), "high": num(msg.get("h")),
                                "low": num(msg.get("l")), "close": num(msg.get("c")),
                                "volume": num(msg.get("v"))
                            }
                            if c["time"]:
                                arr = candles[tf]
                                if arr and arr[-1]["time"] == c["time"]: arr[-1] = c
                                else: arr.append(c)
                                state["candles"][tf] = list(arr)
                            if c["close"]: state["price"] = c["close"]
                    state["last_update"] = int(time.time())
                    calculate_signal()
                    await broadcast()
        except Exception as e:
            state["connected"] = False
            state["feed_error"] = str(e)[:180]
            await broadcast()
            await asyncio.sleep(5)

async def liquidation_feed():
    global last_liq_fetch
    async with httpx.AsyncClient(timeout=15) as client:
        while True:
            try:
                # Keyless public trial: 24h window, limited request quota.
                url = f"{BLOCKMETRIC}/heatmap/BTC"
                r = await client.get(url, params={"tf": "15m", "hours": "24"}, headers={"X-Blockmetric-Access": "public"})
                r.raise_for_status()
                state["liquidation"] = r.json()
                state["liquidation_status"] = "updated"
                state["liquidation_updated"] = int(time.time())
            except Exception as e:
                state["liquidation_status"] = "unavailable: " + str(e)[:120]
            await broadcast()
            await asyncio.sleep(3600)  # keyless trial: keep to at most one request per hour

@asynccontextmanager
async def lifespan(app: FastAPI):
    tasks = [asyncio.create_task(delta_feed()), asyncio.create_task(liquidation_feed())]
    yield
    for t in tasks: t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

app = FastAPI(title="BTCUSD Free AI Analysis Dashboard", lifespan=lifespan)
app.mount("/static", StaticFiles(directory="static"), name="static")

@app.get("/")
async def home():
    return FileResponse("static/index.html")

@app.get("/api/state")
async def get_state():
    return state

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    try:
        await ws.send_text(json.dumps(state, default=str))
        while True: await ws.receive_text()
    except WebSocketDisconnect:
        clients.discard(ws)
