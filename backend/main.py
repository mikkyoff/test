import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import timedelta

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from BinaryOptionsToolsV2 import PocketOptionAsync

SSID = os.environ.get("POCKET_OPTION_SSID")
ASSETS = ["AUDCAD_otc", "EURGBP_otc"]
PERIOD = 300
N_CLOSED = 50

candle_store = {a: [] for a in ASSETS}
forming_store = {a: None for a in ASSETS}
subscribers: list[WebSocket] = []


def to_epoch(ts) -> int:
    if isinstance(ts, (int, float)):
        return int(ts)
    if isinstance(ts, str):
        from datetime import datetime, timezone
        try:
            return int(datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp())
        except ValueError:
            return int(datetime.strptime(ts, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
    return int(ts)


def raw_candle(c: dict) -> dict:
    """Keep OHLC as exact strings so the frontend can display them verbatim."""
    return {
        "time": to_epoch(c["timestamp"]),
        "open": str(c["open"]),
        "high": str(c["high"]),
        "low": str(c["low"]),
        "close": str(c["close"]),
        "is_closed": bool(c.get("is_closed", False)),
    }


async def stream_asset(client: PocketOptionAsync, symbol: str):
    print(f"[{symbol}] aligned stream starting...")
    while True:
        try:
            sub = await client.subscribe_symbol_time_aligned(symbol, timedelta(seconds=PERIOD))
            async for candle in sub:
                rc = raw_candle(candle)
                if rc["is_closed"]:
                    store = candle_store[symbol]
                    if store and store[-1]["time"] == rc["time"]:
                        store[-1] = rc
                    else:
                        store.append(rc)
                        if len(store) > N_CLOSED:
                            store.pop(0)
                    forming_store[symbol] = None
                    msg = {"symbol": symbol, "type": "closed", "candle": rc, "history": store}
                else:
                    forming_store[symbol] = rc
                    msg = {"symbol": symbol, "type": "forming", "candle": rc}

                for ws in subscribers[:]:
                    try:
                        await ws.send_text(json.dumps(msg))
                    except Exception:
                        if ws in subscribers:
                            subscribers.remove(ws)
        except Exception as e:
            print(f"[{symbol}] stream error: {e!r}. Backing off 10s...")
            await asyncio.sleep(10)


@asynccontextmanager
async def lifespan(app: FastAPI):
    if not SSID:
        raise RuntimeError("POCKET_OPTION_SSID is not set")
    async with PocketOptionAsync(SSID) as client:
        await client.wait_for_assets()
        print("[lifespan] connected, starting streams")
        tasks = [asyncio.create_task(stream_asset(client, a)) for a in ASSETS]
        yield
        for t in tasks:
            t.cancel()


app = FastAPI(lifespan=lifespan)


@app.get("/health")
async def health():
    return JSONResponse({
        "status": "ok",
        "assets": {a: {"closed": len(candle_store[a]), "forming": forming_store[a] is not None} for a in ASSETS},
    })


@app.get("/snapshot")
async def snapshot():
    """Optional REST snapshot: returns the exact string OHLC for every stored candle."""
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
