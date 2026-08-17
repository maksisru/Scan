from pathlib import Path

path = Path("src/spreads/exchanges/ws_feeds.py")
text = path.read_text(encoding="utf-8")

start = text.index("class KucoinWSFeed(WSFeed):")
end = text.index("class BingXWSFeed(WSFeed):", start)

new_class = '''class KucoinWSFeed(WSFeed):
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
        chunks = list(_chunks(self.symbols, 100))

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


'''

path.write_text(
    text[:start] + new_class + text[end:],
    encoding="utf-8",
)

print("KuCoin WS adapter replaced successfully.")