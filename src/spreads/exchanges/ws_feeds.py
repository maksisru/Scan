"""WebSocket-only live market-data feeds for all supported futures exchanges.

REST is used only by the application startup discovery layer (and nowhere in
this module).  Each exchange adapter converts exchange-native symbols to the
single internal canonical format, e.g. BTCUSDT.
"""
from __future__ import annotations

import asyncio
import gzip
import json
import logging
import time
import uuid
from abc import ABC, abstractmethod
from typing import Any, Iterable

import aiohttp

from .base import ExchangePrices, to_canonical_symbol, to_exchange_symbol

logger = logging.getLogger(__name__)

RECONNECT_DELAY_SEC = 5.0
RECEIVE_TIMEOUT_SEC = 90.0


def _chunks(items: list[str], size: int) -> Iterable[list[str]]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


def _s(value: Any, fallback: str = "0") -> str:
    if value is None or value == "":
        return fallback
    return str(value)


def _mid(bid: str, ask: str, fallback: str = "0") -> str:
    try:
        b = float(bid)
        a = float(ask)
        if b > 0 and a > 0:
            return str((b + a) / 2)
    except Exception:
        pass
    return fallback


class WSFeed(ABC):
    """Common lifecycle/state handling."""

    exchange: str

    def __init__(self, symbols: Iterable[str], reconnect_delay: float = RECONNECT_DELAY_SEC):
        self.symbols = sorted({str(s).upper() for s in symbols if s})
        self._prices: dict[str, ExchangePrices] = {}
        self._running = False
        self._task: asyncio.Task | None = None
        self._reconnect_delay = reconnect_delay
        self._connected = False
        self._last_msg_ts = 0.0
        self._active_connections = 0
        self._connection_count = 0

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._run(), name=f"{self.exchange}-ws")
        logger.info("%s WS feed started (%d symbols)", self.exchange, len(self.symbols))

    async def stop(self) -> None:
        self._running = False
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        self._connected = False
        self._active_connections = 0
        logger.info("%s WS feed stopped", self.exchange)

    async def _run(self) -> None:
        try:
            await self._connect()
        except asyncio.CancelledError:
            return
        except Exception as exc:
            logger.exception("%s WS feed failed: %s", self.exchange, exc)
        finally:
            self._connected = False

    async def _socket_enter(self) -> None:
        self._active_connections += 1
        self._connection_count += 1
        self._connected = self._active_connections > 0

    async def _socket_exit(self) -> None:
        self._active_connections = max(0, self._active_connections - 1)
        self._connected = self._active_connections > 0

    def _touch(self) -> None:
        self._last_msg_ts = time.time()

    @abstractmethod
    async def _connect(self) -> None:
        ...

    def get_prices(self) -> dict[str, ExchangePrices]:
        return dict(self._prices)

    @property
    def is_connected(self) -> bool:
        return self._connected

    @property
    def symbols_count(self) -> int:
        return len(self._prices)

    @property
    def expected_symbols(self) -> int:
        return len(self.symbols)

    @property
    def last_msg_age_sec(self) -> float:
        return time.time() - self._last_msg_ts if self._last_msg_ts else -1.0

    @property
    def connections(self) -> int:
        return self._active_connections

    @property
    def connection_attempts(self) -> int:
        return self._connection_count


class BinanceWSFeed(WSFeed):
    exchange = "binance"

    async def _connect_one(self, streams: list[str]) -> None:
        # Binance allows up to 1024 streams per connection. Keeping each URL
        # below ~500 streams avoids oversized URLs/proxy limits.
        url = "wss://fstream.binance.com/stream?streams=" + "/".join(streams + ["!markPrice@arr@1s"])
        while self._running:
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(url, heartbeat=20, receive_timeout=RECEIVE_TIMEOUT_SEC) as ws:
                        await self._socket_enter()
                        try:
                            logger.info("binance WS connected: %d streams", len(streams) + 1)
                            async for msg in ws:
                                if not self._running:
                                    break
                                if msg.type == aiohttp.WSMsgType.TEXT:
                                    self._touch()
                                    self._handle(msg.data)
                                elif msg.type == aiohttp.WSMsgType.ERROR:
                                    raise RuntimeError(f"Binance WS error: {ws.exception()}")
                                elif msg.type == aiohttp.WSMsgType.CLOSED:
                                    break
                        finally:
                            await self._socket_exit()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("binance socket disconnected: %s; reconnect in %.1fs", exc, self._reconnect_delay)
            if self._running:
                await asyncio.sleep(self._reconnect_delay)

    async def _connect(self) -> None:
        streams = [f"{s.lower()}@bookTicker" for s in self.symbols if s.endswith("USDT")]
        chunks = list(_chunks(streams, 700))
        if not chunks:
            return
        await asyncio.gather(*(self._connect_one(c) for c in chunks))

    def _handle(self, raw: str) -> None:
        try:
            wrapper = json.loads(raw)
            d = wrapper.get("data", wrapper)
            if isinstance(d, list):
                for item in d:
                    if isinstance(item, dict):
                        self._handle_one(item)
            elif isinstance(d, dict):
                self._handle_one(d)
        except Exception as exc:
            logger.debug("binance parse error: %s", exc)

    def _handle_one(self, d: dict[str, Any]) -> None:
        event = d.get("e")
        if event == "markPriceUpdate":
            sym = str(d.get("s") or "").upper()
            e = self._prices.get(sym)
            if e is not None:
                e.mark = _s(d.get("p"), e.mark)
                e.funding = _s(d.get("r"), e.funding)
            return
        if not ("b" in d and "a" in d):
            return
        sym = str(d.get("s") or "").upper()
        if not sym.endswith("USDT"):
            return
        bid, ask = _s(d.get("b")), _s(d.get("a"))
        e = self._prices.get(sym)
        if e is None:
            e = ExchangePrices(exchange="binance", bid=bid, ask=ask, last=_mid(bid, ask), mark=_mid(bid, ask), funding="0")
            self._prices[sym] = e
        else:
            e.bid, e.ask, e.last = bid, ask, _mid(bid, ask, e.last)


class BybitWSFeed(WSFeed):
    exchange = "bybit"
    ws_url = "wss://stream.bybit.com/v5/public/linear"

    async def _connect(self) -> None:
        topics = [f"tickers.{to_exchange_symbol(s, 'bybit')}" for s in self.symbols]
        async with aiohttp.ClientSession() as session:
            async with session.ws_connect(self.ws_url, heartbeat=20, receive_timeout=RECEIVE_TIMEOUT_SEC) as ws:
                await self._socket_enter()
                try:
                    # Bybit permits 10 topics per subscribe message. Keep a
                    # small delay so we do not burst hundreds of control frames.
                    for batch in _chunks(topics, 10):
                        await ws.send_json({"op": "subscribe", "args": batch})
                        await asyncio.sleep(0.05)
                    logger.info("bybit WS connected: %d subscriptions", len(topics))
                    async for msg in ws:
                        if not self._running:
                            break
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            self._touch()
                            self._handle(msg.data, ws)
                        elif msg.type == aiohttp.WSMsgType.ERROR:
                            raise RuntimeError(f"Bybit WS error: {ws.exception()}")
                        elif msg.type == aiohttp.WSMsgType.CLOSED:
                            break
                finally:
                    await self._socket_exit()
        if self._running:
            await asyncio.sleep(self._reconnect_delay)
            await self._connect()

    def _handle(self, raw: str, ws: aiohttp.ClientWebSocketResponse) -> None:
        try:
            d = json.loads(raw)
            if d.get("op") == "ping":
                asyncio.create_task(ws.send_json({"op": "pong"}))
                return
            if not str(d.get("topic") or "").startswith("tickers."):
                return
            t = d.get("data") or {}
            sym = str(t.get("symbol") or "").upper()
            if not sym:
                return
            # Bybit ticker messages can be delta/partial updates.  Never
            # replace a previously valid BBO with 0 just because one field is
            # absent in the current message, and NEVER use lastPrice as a
            # fallback for executable bid/ask.
            e = self._prices.get(sym)
            if e is None:
                e = ExchangePrices(
                    exchange="bybit",
                    bid=_s(t.get("bid1Price")),
                    ask=_s(t.get("ask1Price")),
                    last=_s(t.get("lastPrice")),
                    mark=_s(t.get("markPrice") or t.get("lastPrice")),
                    funding=_s(t.get("fundingRate") or t.get("fundRate")),
                )
                self._prices[sym] = e
            else:
                if t.get("bid1Price") not in (None, ""):
                    e.bid = _s(t.get("bid1Price"), e.bid)
                if t.get("ask1Price") not in (None, ""):
                    e.ask = _s(t.get("ask1Price"), e.ask)
                if t.get("lastPrice") not in (None, ""):
                    e.last = _s(t.get("lastPrice"), e.last)
                if t.get("markPrice") not in (None, ""):
                    e.mark = _s(t.get("markPrice"), e.mark)
                elif t.get("lastPrice") not in (None, "") and e.mark == "0":
                    e.mark = _s(t.get("lastPrice"), e.mark)
                if t.get("fundingRate") not in (None, ""):
                    e.funding = _s(t.get("fundingRate"), e.funding)
                elif t.get("fundRate") not in (None, ""):
                    e.funding = _s(t.get("fundRate"), e.funding)
        except Exception as exc:
            logger.debug("bybit parse error: %s", exc)


class MexcWSFeed(WSFeed):
    exchange = "mexc"
    ws_url = "wss://contract.mexc.com/edge"

    async def _connect_one(self, symbols: list[str]) -> None:
        # MEXC documents sub.ticker per contract and JSON ping/pong. Keep
        # chunks small and run each socket independently so one failure does
        # not reset the entire universe.
        while self._running:
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(self.ws_url, heartbeat=None, receive_timeout=RECEIVE_TIMEOUT_SEC) as ws:
                        await self._socket_enter()
                        try:
                            for sym in symbols:
                                await ws.send_json({
                                    "method": "sub.ticker",
                                    "param": {"symbol": to_exchange_symbol(sym, "mexc")},
                                })
                                await asyncio.sleep(0.05)
                            logger.info("mexc WS connected: %d subscriptions", len(symbols))

                            async def pinger() -> None:
                                while self._running:
                                    await asyncio.sleep(12)
                                    try:
                                        await ws.send_json({"method": "ping"})
                                    except Exception:
                                        return

                            ping_task = asyncio.create_task(pinger())
                            try:
                                async for msg in ws:
                                    if not self._running:
                                        break
                                    if msg.type == aiohttp.WSMsgType.TEXT:
                                        self._touch()
                                        self._handle(msg.data)
                                    elif msg.type == aiohttp.WSMsgType.BINARY:
                                        self._touch()
                                        self._handle_bytes(msg.data)
                                    elif msg.type == aiohttp.WSMsgType.ERROR:
                                        raise RuntimeError(f"MEXC WS error: {ws.exception()}")
                                    elif msg.type == aiohttp.WSMsgType.CLOSED:
                                        break
                            finally:
                                ping_task.cancel()
                                try:
                                    await ping_task
                                except asyncio.CancelledError:
                                    pass
                        finally:
                            await self._socket_exit()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("mexc socket disconnected: %s; reconnect in %.1fs", exc, self._reconnect_delay)
            if self._running:
                await asyncio.sleep(self._reconnect_delay)

    async def _connect(self) -> None:
        chunks = list(_chunks(self.symbols, 100))
        if not chunks:
            return
        await asyncio.gather(*(self._connect_one(c) for c in chunks))

    def _handle_bytes(self, raw: bytes) -> None:
        try:
            try:
                raw = gzip.decompress(raw)
            except Exception:
                pass
            self._handle(raw.decode())
        except Exception as exc:
            logger.debug("mexc binary parse error: %s", exc)

    def _handle(self, raw: str) -> None:
        try:
            d = json.loads(raw)
            if d.get("channel") == "pong":
                return
            if str(d.get("channel") or "").lower() not in ("push.ticker", "ticker"):
                return
            t = d.get("data") or {}
            if not isinstance(t, dict):
                return
            sym = to_canonical_symbol(t.get("symbol") or d.get("symbol") or "")
            if not sym.endswith("USDT"):
                return
            last = _s(t.get("lastPrice"))
            self._prices[sym] = ExchangePrices(
                exchange="mexc",
                bid=_s(t.get("bid1"), last),
                ask=_s(t.get("ask1"), last),
                last=last,
                mark=_s(t.get("fairPrice"), last),
                funding=_s(t.get("fundingRate")),
            )
        except Exception as exc:
            logger.debug("mexc parse error: %s", exc)


class GateWSFeed(WSFeed):
    exchange = "gate"
    ws_url = "wss://fx-ws.gateio.ws/v4/ws/usdt"

    async def _connect(self) -> None:
        contracts = [to_exchange_symbol(s, "gate") for s in self.symbols]
        async with aiohttp.ClientSession() as session:
            async with session.ws_connect(self.ws_url, heartbeat=20, receive_timeout=RECEIVE_TIMEOUT_SEC) as ws:
                await self._socket_enter()
                try:
                    for batch in _chunks(contracts, 100):
                        now = int(time.time())
                        await ws.send_json({"time": now, "channel": "futures.tickers", "event": "subscribe", "payload": batch})
                        await ws.send_json({"time": now, "channel": "futures.book_ticker", "event": "subscribe", "payload": batch})
                        await asyncio.sleep(0.05)
                    logger.info("gate WS connected: %d contracts", len(contracts))
                    async for msg in ws:
                        if not self._running:
                            break
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            self._touch()
                            self._handle(msg.data)
                        elif msg.type == aiohttp.WSMsgType.ERROR:
                            raise RuntimeError(f"Gate WS error: {ws.exception()}")
                        elif msg.type == aiohttp.WSMsgType.CLOSED:
                            break
                finally:
                    await self._socket_exit()
        if self._running:
            await asyncio.sleep(self._reconnect_delay)
            await self._connect()

    def _handle(self, raw: str) -> None:
        try:
            d = json.loads(raw)
            ch, r = d.get("channel"), d.get("result")
            if ch == "futures.tickers":
                items = r if isinstance(r, list) else [r]
                for t in items:
                    if not isinstance(t, dict):
                        continue
                    sym = to_canonical_symbol(t.get("contract") or "")
                    if not sym.endswith("USDT"):
                        continue
                    e = self._prices.setdefault(sym, ExchangePrices(exchange="gate", bid="0", ask="0", last="0", mark="0", funding="0"))
                    e.last = _s(t.get("last"), e.last)
                    e.mark = _s(t.get("mark_price"), e.mark or e.last)
                    e.funding = _s(t.get("funding_rate"), e.funding)
            elif ch == "futures.book_ticker" and isinstance(r, dict):
                sym = to_canonical_symbol(r.get("s") or r.get("contract") or "")
                if not sym.endswith("USDT"):
                    return
                e = self._prices.setdefault(sym, ExchangePrices(exchange="gate", bid="0", ask="0", last="0", mark="0", funding="0"))
                e.bid = _s(r.get("b"), e.bid)
                e.ask = _s(r.get("a"), e.ask)
        except Exception as exc:
            logger.debug("gate parse error: %s", exc)


class KucoinWSFeed(WSFeed):
    exchange = "kucoin"

    # KuCoin Classic Futures requires a public token obtained
    # from /api/v1/bullet-public before opening the websocket.
    token_url = "https://api-futures.kucoin.com/api/v1/bullet-public"

    async def _get_token(self, session: aiohttp.ClientSession) -> tuple[str, str, int]:
        async with session.post(self.token_url) as response:
            response.raise_for_status()
            payload = await response.json()

        if payload.get("code") != "200000":
            raise RuntimeError(f"KuCoin token error: {payload}")

        data = payload.get("data") or {}
        token = data.get("token")
        servers = data.get("instanceServers") or []

        if not token or not servers:
            raise RuntimeError(f"KuCoin token response is incomplete: {payload}")

        server = servers[0]
        endpoint = str(server.get("endpoint") or "").rstrip("/")
        ping_interval = int(server.get("pingInterval") or 18000)

        if not endpoint:
            raise RuntimeError(f"KuCoin websocket endpoint missing: {payload}")

        return token, endpoint, ping_interval

    async def _heartbeat(self, ws: aiohttp.ClientWebSocketResponse, interval_ms: int) -> None:
        interval = max(5.0, min((interval_ms / 1000.0) * 0.8, 15.0))

        while self._running and not ws.closed:
            await asyncio.sleep(interval)

            if ws.closed or not self._running:
                break

            await ws.send_json({
                "id": str(uuid.uuid4()),
                "type": "ping",
            })

    async def _connect_one(self, symbols: list[str]) -> None:
        while self._running:
            heartbeat_task = None

            try:
                timeout = aiohttp.ClientTimeout(
                    total=None,
                    connect=15,
                    sock_connect=15,
                    sock_read=RECEIVE_TIMEOUT_SEC,
                )

                async with aiohttp.ClientSession(timeout=timeout) as session:
                    token, endpoint, ping_interval = await self._get_token(session)

                    connect_id = uuid.uuid4().hex
                    ws_url = (
                        f"{endpoint}"
                        f"?token={token}"
                        f"&connectId={connect_id}"
                    )

                    async with session.ws_connect(
                        ws_url,
                        heartbeat=None,
                        receive_timeout=RECEIVE_TIMEOUT_SEC,
                    ) as ws:

                        await self._socket_enter()

                        try:
                            # KuCoin sends a welcome message after connection.
                            # Wait briefly for it before subscribing.
                            try:
                                welcome = await asyncio.wait_for(
                                    ws.receive(),
                                    timeout=10.0,
                                )

                                if welcome.type == aiohttp.WSMsgType.TEXT:
                                    try:
                                        welcome_data = json.loads(welcome.data)
                                        if welcome_data.get("type") == "error":
                                            raise RuntimeError(
                                                f"KuCoin websocket error: {welcome.data}"
                                            )
                                    except json.JSONDecodeError:
                                        pass

                            except asyncio.TimeoutError:
                                logger.warning(
                                    "kucoin welcome timeout; reconnecting"
                                )
                                continue

                            heartbeat_task = asyncio.create_task(
                                self._heartbeat(ws, ping_interval),
                                name="kucoin-heartbeat",
                            )

                            subscribed = 0

                            for sym in symbols:
                                exchange_symbol = to_exchange_symbol(
                                    sym,
                                    "kucoin",
                                )

                                await ws.send_json({
                                    "id": str(uuid.uuid4()),
                                    "type": "subscribe",
                                    "topic": (
                                        "/contractMarket/tickerV2:"
                                        f"{exchange_symbol}"
                                    ),
                                    "privateChannel": False,
                                    "response": False,
                                })

                                subscribed += 1

                                # Avoid flooding KuCoin control messages.
                                await asyncio.sleep(0.05)

                            logger.info(
                                "kucoin WS connected: %d subscriptions",
                                subscribed,
                            )

                            async for msg in ws:
                                if not self._running:
                                    break

                                if msg.type == aiohttp.WSMsgType.TEXT:
                                    self._touch()
                                    self._handle(msg.data)

                                elif msg.type == aiohttp.WSMsgType.ERROR:
                                    raise RuntimeError(
                                        f"KuCoin WS error: {ws.exception()}"
                                    )

                                elif msg.type in (
                                    aiohttp.WSMsgType.CLOSED,
                                    aiohttp.WSMsgType.CLOSING,
                                ):
                                    break

                        finally:
                            if heartbeat_task is not None:
                                heartbeat_task.cancel()
                                try:
                                    await heartbeat_task
                                except asyncio.CancelledError:
                                    pass

                            await self._socket_exit()

            except asyncio.CancelledError:
                raise

            except Exception as exc:
                logger.warning(
                    "kucoin socket disconnected: %s; reconnect in %.1fs",
                    exc,
                    self._reconnect_delay,
                )

            if self._running:
                await asyncio.sleep(self._reconnect_delay)

    async def _connect(self) -> None:
        # Keep the number of simultaneous subscriptions manageable.
        # Each connection receives its own valid KuCoin public token.
        chunks = list(_chunks(self.symbols, 70))

        if not chunks:
            return

        await asyncio.gather(
            *(self._connect_one(chunk) for chunk in chunks)
        )

    def _handle(self, raw: str) -> None:
        try:
            data = json.loads(raw)

            if data.get("type") != "message":
                return

            if data.get("subject") != "tickerV2":
                return

            payload = data.get("data") or {}

            exchange_symbol = payload.get("symbol") or ""
            sym = to_canonical_symbol(exchange_symbol)

            if not sym.endswith("USDT"):
                return

            bid = _s(payload.get("bestBidPrice"))
            ask = _s(payload.get("bestAskPrice"))

            if float(bid or 0) <= 0 or float(ask or 0) <= 0:
                return

            last = _mid(bid, ask)

            self._prices[sym] = ExchangePrices(
                exchange="kucoin",
                bid=bid,
                ask=ask,
                last=last,
                mark=last,
                funding="0",
            )

        except Exception as exc:
            logger.debug("kucoin parse error: %s", exc)


# ВАЖНО: Для вашего сервиса, замените соответствующий метод в классе BingXWSFeed

class BingXWSFeed(WSFeed):
    exchange = "bingx"
    # ✅ ИСПРАВЛЕННЫЙ URL для USDT-M фьючерсов
    ws_url = "wss://open-api-swap.bingx.com/swap-market"

    async def _connect_one(self, symbols: list[str]) -> None:
        while self._running:
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        self.ws_url,
                        heartbeat=20,
                        receive_timeout=RECEIVE_TIMEOUT_SEC
                    ) as ws:
                        await self._socket_enter()
                        try:
                            # ✅ ИСПРАВЛЕННЫЙ формат символа
                            for sym in symbols:
                                # BTCUSDT -> BTC-USDT (документированный формат)
                                if sym.endswith("USDT"):
                                    bingx_symbol = f"{sym[:-4]}-USDT"
                                else:
                                    continue
                                
                                await ws.send_json({
                                    "id": str(uuid.uuid4()),
                                    "reqType": "sub",
                                    "dataType": f"{bingx_symbol}@bookTicker",
                                })
                                await asyncio.sleep(0.05)
                            
                            logger.info("bingx WS connected: %d subscriptions", len(symbols))
                            
                            # ✅ ИСПРАВЛЕННАЯ обработка входящих сообщений
                            async for msg in ws:
                                if not self._running:
                                    break
                                if msg.type == aiohttp.WSMsgType.TEXT:
                                    self._touch()
                                    self._handle(msg.data, ws)
                                elif msg.type == aiohttp.WSMsgType.BINARY:
                                    self._touch()
                                    self._handle_binary(msg.data, ws)
                                elif msg.type == aiohttp.WSMsgType.ERROR:
                                    raise RuntimeError(f"BingX WS error: {ws.exception()}")
                                elif msg.type == aiohttp.WSMsgType.CLOSED:
                                    break
                                    
                        finally:
                            await self._socket_exit()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("bingx socket disconnected: %s; reconnect in %.1fs", exc, self._reconnect_delay)
            if self._running:
                await asyncio.sleep(self._reconnect_delay)

    async def _connect(self) -> None:
        # ✅ Разбиваем на чанки по 20, как в документации
        chunks = list(_chunks(self.symbols, 20))
        if not chunks:
            return
        logger.info(f"bingx: connecting {len(chunks)} chunks with {len(self.symbols)} total symbols")
        await asyncio.gather(*(self._connect_one(c) for c in chunks))

    def _handle_binary(self, raw: bytes, ws: aiohttp.ClientWebSocketResponse) -> None:
        """Обработка GZIP-сжатых бинарных сообщений согласно документации"""
        try:
            import gzip
            import io
            compressed_data = gzip.GzipFile(fileobj=io.BytesIO(raw), mode='rb')
            decompressed_data = compressed_data.read()
            text = decompressed_data.decode('utf-8')
            self._handle(text, ws)
        except Exception as exc:
            logger.debug("bingx binary decompression error: %s", exc)

    def _handle(self, raw: str, ws: aiohttp.ClientWebSocketResponse) -> None:
        """Обработка распакованных текстовых сообщений"""
        try:
            # ✅ КОРРЕКТНАЯ обработка Ping/Pong по документации
            if raw == "Ping":
                asyncio.create_task(ws.send_str("Pong"))
                return

            data = json.loads(raw)
            
            # ✅ Проверка на ping в JSON
            if "ping" in data:
                asyncio.create_task(ws.send_json({"pong": data["ping"]}))
                return

            if data.get("code") != 0:
                return
                
            data_type = str(data.get("dataType") or "")
            payload = data.get("data") or {}
            
            if "bookTicker" in data_type:
                if "@" in data_type:
                    raw_sym = data_type.split("@", 1)[0]
                else:
                    raw_sym = data_type
                
                # ✅ ИСПРАВЛЕННОЕ преобразование: BTC-USDT -> BTCUSDT
                sym = raw_sym.replace("-", "")
                
                bid = _s(payload.get("b", "0"))
                ask = _s(payload.get("a", "0"))
                
                if float(bid) <= 0 or float(ask) <= 0:
                    return
                    
                last = _mid(bid, ask)
                
                self._prices[sym] = ExchangePrices(
                    exchange="bingx",
                    bid=bid,
                    ask=ask,
                    last=last,
                    mark=last,
                    funding="0"
                )
                
        except json.JSONDecodeError:
            logger.debug("bingx: invalid JSON: %s", raw[:100])
        except Exception as exc:
            logger.debug("bingx parse error: %s", exc)


class BitgetWSFeed(WSFeed):
    exchange = "bitget"
    ws_url = "wss://ws.bitget.com/v2/ws/public"

    async def _connect(self) -> None:
        args = [{"instType": "USDT-FUTURES", "channel": "ticker", "instId": to_exchange_symbol(s, "bitget")} for s in self.symbols]
        async with aiohttp.ClientSession() as session:
            async with session.ws_connect(self.ws_url, heartbeat=20, receive_timeout=RECEIVE_TIMEOUT_SEC) as ws:
                await self._socket_enter()
                try:
                    for batch in _chunks(args, 30):
                        await ws.send_json({"op": "subscribe", "args": batch})
                        await asyncio.sleep(0.05)
                    logger.info("bitget WS connected: %d subscriptions", len(args))
                    async for msg in ws:
                        if not self._running:
                            break
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            self._touch()
                            if msg.data == "ping":
                                await ws.send_str("pong")
                            else:
                                self._handle(msg.data)
                        elif msg.type == aiohttp.WSMsgType.ERROR:
                            raise RuntimeError(f"Bitget WS error: {ws.exception()}")
                        elif msg.type == aiohttp.WSMsgType.CLOSED:
                            break
                finally:
                    await self._socket_exit()
        if self._running:
            await asyncio.sleep(self._reconnect_delay)
            await self._connect()

    def _handle(self, raw: str) -> None:
        try:
            d = json.loads(raw)
            if d.get("action") not in ("snapshot", "update"):
                return
            for t in d.get("data") or []:
                sym = str(t.get("symbol") or t.get("instId") or "").upper()
                if not sym.endswith("USDT"):
                    continue
                last = _s(t.get("lastPr"))
                self._prices[sym] = ExchangePrices(
                    exchange="bitget",
                    bid=_s(t.get("bidPr"), last),
                    ask=_s(t.get("askPr"), last),
                    last=last,
                    mark=_s(t.get("markPrice") or t.get("indexPrice"), last),
                    funding=_s(t.get("fundingRate")),
                )
        except Exception as exc:
            logger.debug("bitget parse error: %s", exc)


def build_ws_feeds(symbols: list[str], reconnect_delay: float = RECONNECT_DELAY_SEC,
                   http_timeout: float = 20.0) -> dict[str, WSFeed]:
    return {
        "binance": BinanceWSFeed(symbols, reconnect_delay),
        "bybit": BybitWSFeed(symbols, reconnect_delay),
        "mexc": MexcWSFeed(symbols, reconnect_delay),
        "gate": GateWSFeed(symbols, reconnect_delay),
        "kucoin": KucoinWSFeed(symbols, reconnect_delay),
        "bingx": BingXWSFeed(symbols, reconnect_delay),
        "bitget": BitgetWSFeed(symbols, reconnect_delay),
    }