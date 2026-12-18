import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from BinaryOptionsToolsV2 import PocketOptionAsync

SSID = os.environ.get("POCKET_OPTION_SSID")
ASSETS = ["AUDCAD_otc", "EURGBP_otc"]
PERIOD = 300          # 5 minutes in seconds
N_CLOSED = 50

candle_store = {a: [] for a in ASSETS}
forming_store = {a: None for a in ASSETS}
subscribers: list[WebSocket] = []


def to_epoch(ts) -> int:
    if isinstance(ts, (int, float)):
        return int(ts)
    if isinstance(ts, str):
        try:
            return int(datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp())
        except ValueError:
            return int(datetime.strptime(ts, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
    return int(ts)


def raw_candle(c: dict) -> dict:
    return {
        "time": to_epoch(c.get("time", c.get("timestamp"))),
        "open": str(c["open"]),
        "high": str(c["high"]),
        "low": str(c["low"]),
        "close": str(c["close"]),
        "is_closed": bool(c.get("is_closed", False)),
    }


async def stream_asset(client: PocketOptionAsync, symbol: str):
    print(f"[{symbol}] get_candles_live stream starting...")
    while True:
        try:
            async for closed_candles, forming_candle in client.get_candles_live(
                symbol, period=PERIOD, hours=24.0, max_rows=N_CLOSED
            ):
                # Update the closed history
                if closed_candles:
                    converted = []
                    for c in closed_candles[-N_CLOSED:]:
                        rc = raw_candle(c)
                        rc["is_closed"] = True
                        converted.append(rc)
                    candle_store[symbol] = converted
                    msg = {"symbol": symbol, "type": "closed", "history": converted}
                    for ws in subscribers[:]:
                        try:
                            await ws.send_text(json.dumps(msg))
                        except Exception:
                            if ws in subscribers:
                                subscribers.remove(ws)

                # Update the forming candle
                if forming_candle:
                    rc = raw_candle(forming_candle)
                    rc["is_closed"] = False
                    forming_store[symbol] = rc
                    msg = {"symbol": symbol, "type": "forming", "candle": rc}
                    for ws in subscribers[:]:
                        try:
                            await ws.send_text(json.dumps(msg))
                        except Exception:
                            if ws in subscribers:
                                subscribers.remove(ws)

                await asyncio.sleep(0.1)

        except Exception as e:
            print(f"[{symbol}] stream error: {e!r}. Backing off 10s...")
            await asyncio.sleep(10)


@asynccontextmanager
async def lifespan(app: FastAPI):
    if not SSID:
        raise RuntimeError("POCKET_OPTION_SSID is not set")
    async with PocketOptionAsync(SSID) as client:
        await client.wait_for_assets()
        print("[lifespan] connected, starting get_candles_live streams")
        tasks = [asyncio.create_task(stream_asset(client, a)) for a in ASSETS]
        yield
        for t in tasks:
            t.cancel()


app = FastAPI(lifespan=lifespan)


@app.get("/health")
async def health():
    return JSONResponse({
        "status": "ok",
        "assets": {
            a: {
                "closed": len(candle_store[a]),
                "forming": forming_store[a] is not None,
                "forming_ohlc": forming_store[a],
            }
            for a in ASSETS
        },
    })


@app.get("/snapshot")
async def snapshot():
    return JSONResponse({
        "assets": {
            a: {"history": candle_store[a], "forming": forming_store[a]}
            for a in ASSETS
        }
    })


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    subscribers.append(ws)
    try:
        for a in ASSETS:
            await ws.send_text(json.dumps({
                "symbol": a, "type": "snapshot",
                "history": candle_store[a], "forming": forming_store[a],
            }))
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        if ws in subscribers:
            subscribers.remove(ws)


app.mount("/", StaticFiles(directory="frontend", html=True), name="static")
