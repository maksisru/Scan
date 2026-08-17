try:
    import uvloop
    uvloop.install()
except (ImportError, OSError):
    pass

import asyncio
import json
import logging
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Optional

from fastapi import FastAPI, HTTPException, Query, Request, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from . import db
from .config import Settings
from .sqlite_history import SQLiteHistory
from .exchanges import (
    fetch_all_symbols_binance,
    fetch_all_symbols_bingx,
    fetch_all_symbols_bitget,
    fetch_all_symbols_bybit,
    fetch_all_symbols_gate,
    fetch_all_symbols_kucoin,
    fetch_all_symbols_mexc,
)
from .exchanges.ws_feeds import WSFeed, build_ws_feeds
from .middleware import setup_middleware
from .models import ExchangePrice, PricesResponse
from .services import compute_spreads
from .utils import to_decimal_str

settings = Settings()

# REST is used only for initial contract discovery. ALL live market prices,
# BBO, mark price and funding fields are consumed from WebSocket feeds.
_ALL_DISCOVERY = [
    ("bybit", fetch_all_symbols_bybit),
    ("binance", fetch_all_symbols_binance),
    ("mexc", fetch_all_symbols_mexc),
    ("gate", fetch_all_symbols_gate),
    ("kucoin", fetch_all_symbols_kucoin),
    ("bingx", fetch_all_symbols_bingx),
    ("bitget", fetch_all_symbols_bitget),
]

_enabled = {s.strip().lower() for s in (settings.enabled_exchanges or "").split(",") if s.strip()}
DISCOVERY_FETCHERS = (
    [(n, f) for n, f in _ALL_DISCOVERY if n in _enabled]
    if _enabled else _ALL_DISCOVERY
)

if not logging.root.handlers:
    lvl = getattr(logging, str(settings.log_level).upper(), logging.INFO)
    logging.basicConfig(
        level=lvl,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
for _name in ("httpcore", "httpx"):
    logging.getLogger(_name).setLevel(logging.WARNING)
logger = logging.getLogger(__name__)

def _parse_ts(s: Optional[str], default: datetime) -> datetime:
    if not s or not str(s).strip():
        return default
    s = str(s).strip()
    # ISO 8601 or Unix ms
    if s.isdigit():
        return datetime.fromtimestamp(int(s) / 1000, tz=timezone.utc)
    if s.upper().endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _build_response(symbol: str, prices: list[ExchangePrice], errors: list[dict]) -> PricesResponse:
    arb, pairwise = compute_spreads(prices)
    return PricesResponse(
        symbol=symbol,
        prices=prices,
        arbitrage=arb,
        pairwise_spreads=pairwise,
        errors=errors,
    )


async def _broadcast_prices(app: FastAPI) -> None:
    cache = getattr(app.state, "prices_cache", None) or {}
    if not cache:
        return
    clients = getattr(app.state, "ws_clients", None) or set()
    if not clients:
        return
    interval = getattr(settings, "ws_broadcast_interval_sec", 0.0) or 0.0
    if interval > 0:
        last = getattr(app.state, "_ws_last_broadcast_ts", 0.0)
        if time.time() - last < interval:
            return
    sorted_list = sorted(cache.values(), key=lambda r: abs(r.arbitrage.spread_pct), reverse=True)
    payload = [r.model_dump(mode="json") for r in sorted_list]
    payload_json = json.dumps(payload)
    dead = set()
    for ws in list(clients):
        try:
            await ws.send_text(payload_json)
        except Exception:
            dead.add(ws)
    for ws in dead:
        clients.discard(ws)
    app.state._ws_last_broadcast_ts = time.time()


async def _price_update_loop(app: FastAPI) -> None:
    """Build spreads continuously from the in-memory WebSocket snapshots."""
    interval = max(0.05, float(settings.price_update_interval))
    
    # ✅ Переменные для отдельного интервала сохранения истории
    last_history_ts = 0.0
    history_interval = max(0.1, float(getattr(settings, "history_interval", 1.0)))
    
    while True:
        try:
            feeds: dict[str, WSFeed] = getattr(app.state, "ws_feeds", {}) or {}
            if not feeds:
                await asyncio.sleep(interval)
                continue

            t0 = time.perf_counter()
            symbols = [s for s in (getattr(app.state, "symbols", None) or []) if s]
            new_cache: dict[str, PricesResponse] = {}

            for sym in symbols:
                prices: list[ExchangePrice] = []
                errors: list[dict[str, str]] = []
                for name, feed in feeds.items():
                    data = feed.get_prices()
                    ep = data.get(sym)
                    if ep is None:
                        errors.append({"exchange": name, "error": "No WebSocket price yet"})
                        continue
                    prices.append(
                        ExchangePrice(
                            exchange=ep.exchange,
                            bid=to_decimal_str(ep.bid),
                            ask=to_decimal_str(ep.ask),
                            last=to_decimal_str(ep.last),
                            mark=to_decimal_str(ep.mark),
                            funding_rate=to_decimal_str(getattr(ep, "funding", "0")),
                        )
                    )

                if len(prices) >= 2:
                    new_cache[sym] = _build_response(sym, prices, errors)

            if new_cache:
                app.state.prices_cache = new_cache
                await _broadcast_prices(app)

                now_ts = time.time()

                # Секундная история хранится отдельно от PRICE_UPDATE_INTERVAL.
                # При HISTORY_ENABLED=true сохраняем снимок всех доступных монет
                # один раз в HISTORY_INTERVAL секунд.
                history = getattr(app.state, "history_db", None)
                if history is not None and (last_history_ts == 0.0 or now_ts - last_history_ts >= history_interval):
                    try:
                        await history.save_snapshot(new_cache)
                        last_history_ts = now_ts
                    except Exception:
                        logger.exception("SQLite history save failed")

                # Выводим только значимые спреды:
                # +SIGNAL_SPREAD_MIN и выше либо -SIGNAL_SPREAD_MIN и ниже.
                threshold = float(getattr(settings, "signal_spread_min", 0.5))
                signals = [
                    r for r in new_cache.values()
                    if r.arbitrage.spread_pct >= threshold
                    or r.arbitrage.spread_pct <= -threshold
                ]
                if signals:
                    signals.sort(key=lambda r: abs(r.arbitrage.spread_pct), reverse=True)
                    logger.info(
                        "SPREAD SIGNALS | threshold=±%.2f%% | %d coins",
                        threshold, len(signals),
                    )
                    for r in signals:
                        logger.info(
                            "  %s | %+.4f%% | %s",
                            r.symbol,
                            r.arbitrage.spread_pct,
                            r.arbitrage.direction,
                        )

            connected = sum(1 for f in feeds.values() if f.is_connected)
            elapsed = time.perf_counter() - t0
            logger.info(
                "WS spread update: %d coins, %d/%d feeds connected, %.3fs",
                len(new_cache), connected, len(feeds), elapsed,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("WS spread update error: %s", exc)
        await asyncio.sleep(interval)


@asynccontextmanager
async def lifespan(app: FastAPI):
    names = [n for n, _ in DISCOVERY_FETCHERS]
    if not names:
        logger.warning("No exchanges enabled. Set ENABLED_EXCHANGES or leave empty for all.")

    app.state.symbols = []
    app.state.prices_cache = {}
    app.state.ws_clients = set()
    app.state._ws_last_broadcast_ts = 0.0
    app.state.ws_feeds = {}
    app.state.db_pool = None
    app.state.history_db = None

    pool = None
    if settings.database_url:
        pool = await db.create_pool(settings.database_url)
        await db.ensure_schema(pool)
        app.state.db_pool = pool

    if settings.history_enabled:
        history_db = SQLiteHistory(
            settings.history_db_path,
            retention_days=settings.history_retention_days,
        )
        await history_db.start()
        app.state.history_db = history_db
        logger.info(
            "SQLite history enabled: %s | interval=%ss | retention=%sd",
            history_db.path,
            settings.history_interval,
            settings.history_retention_days,
        )

    timeout = float(settings.http_timeout)
    logger.info("Symbol discovery (startup only): %s", ", ".join(names) or "none")
    results = await asyncio.gather(
        *[f(timeout) for _, f in DISCOVERY_FETCHERS],
        return_exceptions=True,
    )
    all_syms: set[str] = set()
    symbols_by_exchange: dict[str, set[str]] = {}
    for (name, _), result in zip(DISCOVERY_FETCHERS, results):
        if isinstance(result, set):
            clean = {str(s).upper() for s in result if s and str(s).upper().endswith("USDT")}
            symbols_by_exchange[name] = clean
            all_syms |= clean
            logger.info("  %s: %d symbols", name, len(clean))
        else:
            symbols_by_exchange[name] = set()
            logger.warning("  %s discovery failed: %s", name, result)

    app.state.symbols_by_exchange = symbols_by_exchange
    app.state.symbols = sorted(all_syms)
    logger.info(
        "Symbol discovery done: %d symbols. Starting WebSocket feeds for: %s",
        len(app.state.symbols), ", ".join(names) or "none",
    )

    feeds: dict[str, WSFeed] = {}
    all_feed_factories = build_ws_feeds(
        app.state.symbols,
        reconnect_delay=float(settings.ws_reconnect_delay_sec),
        http_timeout=float(settings.http_timeout),
    )
    for name in names:
        factory = all_feed_factories.get(name)
        if factory is None:
            continue
        factory.symbols = sorted(symbols_by_exchange.get(name, set()))
        feeds[name] = factory

    app.state.ws_feeds = feeds
    for name, feed in feeds.items():
        await feed.start()
        setattr(app.state, f"{name}_ws_feed", feed)

    logger.info("ALL LIVE MARKET DATA IS WEBSOCKET-ONLY: %s", ", ".join(feeds))

    update_task = asyncio.create_task(_price_update_loop(app))
    try:
        yield
    finally:
        update_task.cancel()
        try:
            await update_task
        except asyncio.CancelledError:
            pass

        for name, feed in list(getattr(app.state, "ws_feeds", {}).items()):
            try:
                await feed.stop()
            except Exception:
                logger.exception("Failed stopping %s WS feed", name)
            setattr(app.state, f"{name}_ws_feed", None)

        history_db = getattr(app.state, "history_db", None)
        if history_db is not None:
            try:
                await history_db.stop()
            except Exception:
                logger.exception("Failed stopping SQLite history")

        if pool is not None:
            await pool.close()
        logger.info("Shutting down.")


app = FastAPI(title="Futures Spreads API", version="0.1.0", lifespan=lifespan)

_cors_raw = (settings.cors_origins or "").strip()
if _cors_raw:
    _origins = ["*"] if _cors_raw == "*" else [o.strip() for o in _cors_raw.split(",") if o.strip()]
    app.add_middleware(
        CORSMiddleware,
        allow_origins=_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

setup_middleware(app)


@app.get("/health")
async def health(request: Request) -> dict:
    feeds: dict[str, dict] = {}
    for name, feed in (getattr(request.app.state, "ws_feeds", {}) or {}).items():
        feeds[f"{name}_ws"] = {
            "connected": feed.is_connected,
            "symbols": feed.symbols_count,
            "expected_symbols": getattr(feed, "expected_symbols", len(feed.symbols)),
            "coverage_pct": round((feed.symbols_count / max(1, getattr(feed, "expected_symbols", len(feed.symbols)))) * 100, 1),
            "last_msg_age_sec": round(feed.last_msg_age_sec, 1) if feed.last_msg_age_sec >= 0 else None,
            "connections": feed.connections,
            "connection_attempts": getattr(feed, "connection_attempts", feed.connections),
        }
    return {
        "status": "ok",
        "market_data": "websocket_only",
        "feeds": feeds,
        "cache_symbols": len(getattr(request.app.state, "prices_cache", {}) or {}),
    }


@app.get("/v1/prices", response_model=None)
async def get_prices(
    request: Request,
    symbol: Optional[str] = Query(None),
) -> PricesResponse | list[PricesResponse]:
    cache = getattr(request.app.state, "prices_cache", None) or {}
    if symbol is not None and str(symbol).strip():
        sym = str(symbol).strip().upper()
        if sym not in cache:
            raise HTTPException(404, f"Symbol {sym!r} not in cache (may not be discovered or first update not done yet)")
        return cache[sym]
    return sorted(cache.values(), key=lambda r: abs(r.arbitrage.spread_pct), reverse=True)


@app.websocket("/v1/ws/prices")
async def ws_prices(websocket: WebSocket) -> None:
    await websocket.accept()
    clients = getattr(websocket.app.state, "ws_clients", None)
    if clients is not None:
        clients.add(websocket)
    try:
        cache = getattr(websocket.app.state, "prices_cache", None) or {}
        if cache:
            sorted_list = sorted(cache.values(), key=lambda r: abs(r.arbitrage.spread_pct), reverse=True)
            payload = [r.model_dump(mode="json") for r in sorted_list]
            await websocket.send_text(json.dumps(payload))
        while True:
            await websocket.receive_text()
    except Exception:
        pass
    finally:
        if clients is not None:
            clients.discard(websocket)




@app.get("/v1/pair-analysis")
async def get_pair_analysis(
    request: Request,
    from_param: Optional[str] = Query(None, alias="from"),
    to_param: Optional[str] = Query(None, alias="to"),
    interval_seconds: int = Query(300, ge=1),
    low: float = Query(-1.0),
    high: float = Query(1.0),
    limit: int = Query(100, ge=1, le=500),
):
    """Rank all symbol + two-exchange combinations using server SQLite history."""
    history = getattr(request.app.state, "history_db", None)
    if history is None:
        return JSONResponse(
            status_code=503,
            content={"error": "SQLite history is disabled: HISTORY_ENABLED=false"},
        )

    now = datetime.now(timezone.utc)
    from_ts = _parse_ts(from_param, now - timedelta(hours=24))
    to_ts = _parse_ts(to_param, now)
    if from_ts >= to_ts:
        raise HTTPException(400, "'from' must be earlier than 'to'")

    rows = await history.analyze_pairs(
        from_ts=from_ts,
        to_ts=to_ts,
        interval_seconds=interval_seconds,
        low=low,
        high=high,
        limit=limit,
    )
    return {
        "from": from_ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "to": to_ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "interval_seconds": interval_seconds,
        "low": low,
        "high": high,
        "results": rows,
    }

@app.get("/v1/spread-history")
async def get_spread_history(
    request: Request,
    symbol: str = Query(...),
    from_param: Optional[str] = Query(None, alias="from"),
    to_param: Optional[str] = Query(None, alias="to"),
    exchange1: Optional[str] = Query(None),
    exchange2: Optional[str] = Query(None),
    interval: Optional[int] = Query(None),
):
    history = getattr(request.app.state, "history_db", None)
    if history is None:
        return JSONResponse(
            status_code=503,
            content={"error": "Spread history is disabled: HISTORY_ENABLED=false"},
        )

    now = datetime.now(timezone.utc)
    from_ts = _parse_ts(from_param, now - timedelta(hours=24))
    to_ts = _parse_ts(to_param, now)

    rows = await history.get_history(
        symbol.strip().upper(),
        from_ts,
        to_ts,
        exchange1.strip().lower() if exchange1 else None,
        exchange2.strip().lower() if exchange2 else None,
        interval_seconds=interval,
    )

    def _ts_iso(dt: datetime) -> str:
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    return {
        "symbol": symbol.strip().upper(),
        "from": _ts_iso(from_ts),
        "to": _ts_iso(to_ts),
        "exchange1": exchange1.lower() if exchange1 else None,
        "exchange2": exchange2.lower() if exchange2 else None,
        "interval_seconds": interval,
        "series": rows,
    }
