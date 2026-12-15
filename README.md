# BTCUSD Free Public-Data Analysis Dashboard

## What this MVP does
- Connects to Delta Exchange India public WebSocket for BTCUSD `ob_l2`, `trades`, `candlestick_5m`, `candlestick_15m`, `candlestick_1h`.
- Calculates a basic order-book notional imbalance, estimated CVD and price-bucket footprint.
- Polls Blockmetric keyless public BTC liquidation heatmap every five minutes.
- Displays a rule-based BUY / SELL / WAIT idea with indicative Entry / SL / TP.
- Contains no exchange account login, trading API key, order endpoint or order placement code.

## Important limitations
- This is a starter MVP, not a validated trading system. The signal formula is deliberately labelled "Rule-based Beta"; it is not an LLM/ChatGPT prediction and its score is not win probability.
- Delta L2 is only the top 15 levels, not all resting liquidity. Orders can be cancelled.
- Public trade `buyer_role` is used as a proxy for aggressor direction: taker buyer => buy aggression; maker buyer => sell aggression. Verify against live exchange examples before relying on CVD.
- Blockmetric keyless access has low request quotas and only a short history. Its liquidation map covers tracked positions/venues, not all Delta users or all centralized exchanges.
- Footprint price buckets are $10 bins and session totals reset when the server restarts.
- The first version does not persist data, backtest, identify true absorption, detect all SMC structures, or call an AI model.
- Never use a disconnected/stale feed to trade. Paper-test and independently validate every calculation.

## Run locally
Python 3.11+ recommended.

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# Android/Termux: source .venv/bin/activate
# Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 8000
```

Open `http://127.0.0.1:8000` on the same device.
To open from another device on the same Wi-Fi, use the computer/server LAN IP, e.g. `http://192.168.x.x:8000`.

## Cloud deployment
Deploy this folder to a Python host that supports long-running WebSocket clients and outbound WebSocket connections. Set the start command to:
`uvicorn main:app --host 0.0.0.0 --port $PORT`

Do not expose the app publicly without HTTPS, authentication, rate limiting and server hardening. Do not add private trading credentials to this read-only project.

## Sources
- Delta Exchange API docs: https://docs.delta.exchange/
- Blockmetric API docs: https://blockmetric.io/docs/api
