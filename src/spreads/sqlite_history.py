"""
SQLite history storage for per-second spread analysis.

Design:
- One SQLite database file per UTC day: data/history_sqlite/history_YYYYMMDD.db
- One row per symbol per HISTORY_INTERVAL.
- Stores bid/ask for all supported exchanges so the GUI can later choose
  any two exchanges without having to record 21 pairwise rows.
- WAL + NORMAL synchronous mode.
- Files older than HISTORY_RETENTION_DAYS are removed automatically.
"""

from __future__ import annotations

import asyncio
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .models import PricesResponse

EXCHANGES = ("bybit", "binance", "mexc", "gate", "kucoin", "bingx", "bitget")

SCHEMA = """
CREATE TABLE IF NOT EXISTS spread_snapshots (
    ts INTEGER NOT NULL,
    symbol TEXT NOT NULL,
    bybit_bid REAL, bybit_ask REAL,
    binance_bid REAL, binance_ask REAL,
    mexc_bid REAL, mexc_ask REAL,
    gate_bid REAL, gate_ask REAL,
    kucoin_bid REAL, kucoin_ask REAL,
    bingx_bid REAL, bingx_ask REAL,
    bitget_bid REAL, bitget_ask REAL,
    PRIMARY KEY (ts, symbol)
);
CREATE INDEX IF NOT EXISTS idx_spread_snapshots_symbol_ts
    ON spread_snapshots(symbol, ts);
"""


def _safe_float(value: Any) -> float | None:
    try:
        v = float(value)
        return v if v > 0 else None
    except (TypeError, ValueError):
        return None


def _row_from_response(ts: int, response: PricesResponse) -> tuple:
    prices = {
        (p.exchange or "").strip().lower(): p
        for p in response.prices
        if p.exchange
    }
    values: list[Any] = [ts, response.symbol.upper()]
    for exchange in EXCHANGES:
        p = prices.get(exchange)
        values.extend([
            _safe_float(p.bid) if p else None,
            _safe_float(p.ask) if p else None,
        ])
    return tuple(values)


class SQLiteHistory:
    def __init__(
        self,
        path: str,
        retention_days: int = 7,
    ) -> None:
        self.base_path = Path(path)
        self.retention_days = max(1, int(retention_days))
        self.base_path.parent.mkdir(parents=True, exist_ok=True)
        self._last_cleanup_day: str | None = None

    @property
    def path(self) -> str:
        return str(self.base_path)

    def _day_path(self, day: datetime) -> Path:
        # If HISTORY_DB_PATH ends with .db, use its parent as the history dir.
        # Otherwise treat it as a directory.
        if self.base_path.suffix.lower() == ".db":
            directory = self.base_path.parent
        else:
            directory = self.base_path
        directory.mkdir(parents=True, exist_ok=True)
        return directory / f"history_{day.strftime('%Y%m%d')}.db"

    @staticmethod
    def _connect(path: Path) -> sqlite3.Connection:
        conn = sqlite3.connect(str(path), timeout=30.0)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA temp_store=MEMORY")
        conn.execute("PRAGMA busy_timeout=30000")
        conn.executescript(SCHEMA)
        return conn

    async def start(self) -> None:
        await asyncio.to_thread(self._start_sync)

    def _start_sync(self) -> None:
        now = datetime.now(timezone.utc)
        path = self._day_path(now)
        conn = self._connect(path)
        conn.close()
        self._cleanup_sync(now)

    async def stop(self) -> None:
        # SQLite connections are opened per batch and closed immediately.
        await asyncio.sleep(0)

    async def save_snapshot(self, cache: dict[str, PricesResponse]) -> None:
        if not cache:
            return
        # Use the same UTC second for every symbol in the batch.
        now = datetime.now(timezone.utc)
        ts = int(now.timestamp())
        rows = [
            _row_from_response(ts, response)
            for response in cache.values()
            if isinstance(response, PricesResponse)
        ]
        if not rows:
            return

        await asyncio.to_thread(self._save_sync, now, rows)

    def _save_sync(self, now: datetime, rows: list[tuple]) -> None:
        path = self._day_path(now)
        conn = self._connect(path)
        try:
            conn.executemany(
                """
                INSERT OR REPLACE INTO spread_snapshots (
                    ts, symbol,
                    bybit_bid, bybit_ask,
                    binance_bid, binance_ask,
                    mexc_bid, mexc_ask,
                    gate_bid, gate_ask,
                    kucoin_bid, kucoin_ask,
                    bingx_bid, bingx_ask,
                    bitget_bid, bitget_ask
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
            conn.commit()
        finally:
            conn.close()

        day_key = now.strftime("%Y-%m-%d")
        if self._last_cleanup_day != day_key:
            self._cleanup_sync(now)
            self._last_cleanup_day = day_key

    def _cleanup_sync(self, now: datetime) -> None:
        if self.base_path.suffix.lower() == ".db":
            directory = self.base_path.parent
        else:
            directory = self.base_path
        if not directory.exists():
            return

        cutoff = now.date() - timedelta(days=self.retention_days - 1)
        for path in directory.glob("history_*.db"):
            try:
                stamp = path.stem.removeprefix("history_")
                day = datetime.strptime(stamp, "%Y%m%d").date()
                if day < cutoff:
                    path.unlink(missing_ok=True)
                    # Remove SQLite sidecar files if they are present.
                    Path(str(path) + "-wal").unlink(missing_ok=True)
                    Path(str(path) + "-shm").unlink(missing_ok=True)
            except (ValueError, OSError):
                continue


    @staticmethod
    def _spread_from_row(
        row: tuple,
        exchange1: str,
        exchange2: str,
    ) -> float | None:
        """Return the best signed executable spread between two exchanges."""
        _ts, _symbol, bid1, ask1, bid2, ask2 = row
        values = (bid1, ask1, bid2, ask2)
        if any(v is None or v <= 0 for v in values):
            return None
        edge_1_to_2 = (bid2 - ask1) / ask1 * 100.0
        edge_2_to_1 = (bid1 - ask2) / ask2 * 100.0
        return edge_1_to_2 if edge_1_to_2 >= edge_2_to_1 else edge_2_to_1

    @staticmethod
    def _opportunities(points: list[tuple[float, float]], low: float, high: float) -> list[dict[str, Any]]:
        """Find COMPLETE threshold-crossing opportunities.

        A pair is counted only when BOTH sides of the configured range are
        crossed in sequence:

        * value <= low  -> entry BELOW, then value >= high -> completed exit
        * value >= high -> entry ABOVE, then value <= low  -> completed exit

        Merely entering one side and returning back inside the range is NOT an
        opportunity. An unfinished position at the end of the analysis window
        is also NOT counted.
        """
        if low > high:
            low, high = high, low

        result: list[dict[str, Any]] = []
        state: str | None = None
        entry_ts: float | None = None
        peak: float | None = None

        for ts, value in points:
            value = float(value)
            ts = float(ts)

            if state is None:
                if value <= low:
                    state = "BELOW"
                    entry_ts = ts
                    peak = value
                elif value >= high:
                    state = "ABOVE"
                    entry_ts = ts
                    peak = value
                continue

            if state == "BELOW":
                peak = min(float(peak), value)
                if value >= high:
                    result.append({
                        "entry_ts": entry_ts,
                        "exit_ts": ts,
                        "peak_spread": peak,
                        "side": "below_to_above",
                        "duration_sec": ts - float(entry_ts),
                    })
                    state = None
                    entry_ts = None
                    peak = None

            elif state == "ABOVE":
                peak = max(float(peak), value)
                if value <= low:
                    result.append({
                        "entry_ts": entry_ts,
                        "exit_ts": ts,
                        "peak_spread": peak,
                        "side": "above_to_below",
                        "duration_sec": ts - float(entry_ts),
                    })
                    state = None
                    entry_ts = None
                    peak = None

        return result

    async def analyze_pairs(
        self,
        from_ts: datetime,
        to_ts: datetime,
        interval_seconds: int,
        low: float,
        high: float,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Analyze all symbol/exchange combinations on the server.

        The database remains one-second resolution. Only this ranking query is
        sampled to the requested analysis interval; Details uses get_history()
        and therefore keeps the raw one-second data.
        """
        interval_seconds = max(1, int(interval_seconds))
        limit = max(1, min(int(limit), 500))
        return await asyncio.to_thread(
            self._analyze_pairs_sync,
            from_ts, to_ts, interval_seconds, low, high, limit,
        )

    def _analyze_pairs_sync(
        self,
        from_ts: datetime,
        to_ts: datetime,
        interval_seconds: int,
        low: float,
        high: float,
        limit: int,
    ) -> list[dict[str, Any]]:
        from_sec = int(from_ts.timestamp())
        to_sec = int(to_ts.timestamp())
        results: list[dict[str, Any]] = []

        exchanges = list(EXCHANGES)
        pair_cols = {
            (a, b): (
                f"{a}_bid", f"{a}_ask", f"{b}_bid", f"{b}_ask"
            )
            for i, a in enumerate(exchanges)
            for b in exchanges[i + 1:]
        }

        days: list[datetime] = []
        cursor = datetime.fromtimestamp(from_sec, tz=timezone.utc).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        end_day = datetime.fromtimestamp(to_sec, tz=timezone.utc).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        while cursor <= end_day:
            days.append(cursor)
            cursor += timedelta(days=1)

        # Accumulate sampled rows by symbol. A 5-minute, 2-day analysis is
        # only ~576 points/symbol instead of tens of millions of raw rows.
        by_symbol: dict[str, list[tuple]] = {}
        select_cols = ["ts", "symbol"]
        for ex in exchanges:
            select_cols.extend([f"{ex}_bid", f"{ex}_ask"])
        cols_sql = ", ".join(select_cols)

        for day in days:
            path = self._day_path(day)
            if not path.exists():
                continue
            conn = self._connect(path)
            try:
                query = f"""
                    SELECT {cols_sql}
                    FROM (
                        SELECT {cols_sql},
                               ROW_NUMBER() OVER (
                                   PARTITION BY symbol, (ts / ?)
                                   ORDER BY ts DESC
                               ) AS rn
                        FROM spread_snapshots
                        WHERE ts BETWEEN ? AND ?
                    )
                    WHERE rn = 1
                    ORDER BY symbol, ts
                """
                rows = conn.execute(query, (interval_seconds, from_sec, to_sec)).fetchall()
                for row in rows:
                    by_symbol.setdefault(str(row[1]).upper(), []).append(row)
            finally:
                conn.close()

        # Column offsets: ts=0, symbol=1, then bid/ask pairs.
        offsets = {
            ex: (2 + i * 2, 3 + i * 2)
            for i, ex in enumerate(exchanges)
        }

        for symbol, rows in by_symbol.items():
            if len(rows) < 2:
                continue
            for ex1, ex2 in pair_cols:
                i1b, i1a = offsets[ex1]
                i2b, i2a = offsets[ex2]
                points: list[tuple[float, float]] = []
                for row in rows:
                    spread = self._spread_from_row(
                        (row[0], row[1], row[i1b], row[i1a], row[i2b], row[i2a]),
                        ex1, ex2,
                    )
                    if spread is not None:
                        points.append((float(row[0]), spread))
                if len(points) < 2:
                    continue

                ops = self._opportunities(points, low, high)
                if not ops:
                    continue

                vals = [p[1] for p in points]
                results.append({
                    "symbol": symbol,
                    "exchange1": ex1,
                    "exchange2": ex2,
                    "opportunities": len(ops),
                    "max_spread": max(vals, key=lambda x: abs(x)),
                    "avg_abs_spread": sum(abs(v) for v in vals) / len(vals),
                    "avg_duration_sec": sum(o["duration_sec"] for o in ops) / len(ops),
                })

        results.sort(
            key=lambda r: (
                r["opportunities"],
                abs(r["max_spread"]),
                r["avg_abs_spread"],
            ),
            reverse=True,
        )
        return results[:limit]

    async def get_history(
        self,
        symbol: str,
        from_ts: datetime,
        to_ts: datetime,
        exchange1: str | None = None,
        exchange2: str | None = None,
        interval_seconds: int | None = None,
    ) -> list[dict[str, Any]]:
        symbol = symbol.strip().upper()
        ex1 = exchange1.strip().lower() if exchange1 else None
        ex2 = exchange2.strip().lower() if exchange2 else None

        if ex1 not in EXCHANGES or ex2 not in EXCHANGES or ex1 == ex2:
            return []

        return await asyncio.to_thread(
            self._get_history_sync,
            symbol,
            from_ts,
            to_ts,
            ex1,
            ex2,
            interval_seconds,
        )

    def _get_history_sync(
        self,
        symbol: str,
        from_ts: datetime,
        to_ts: datetime,
        exchange1: str,
        exchange2: str,
        interval_seconds: int | None,
    ) -> list[dict[str, Any]]:
        # The GUI needs the actual two-exchange history. We calculate the
        # executable edge from ask on the cheap venue and bid on the expensive
        # venue, matching the live spread calculation.
        c1b, c1a = f"{exchange1}_bid", f"{exchange1}_ask"
        c2b, c2a = f"{exchange2}_bid", f"{exchange2}_ask"

        from_sec = int(from_ts.timestamp())
        to_sec = int(to_ts.timestamp())

        days: list[datetime] = []
        cursor = datetime.fromtimestamp(from_sec, tz=timezone.utc).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        end_day = datetime.fromtimestamp(to_sec, tz=timezone.utc).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        while cursor <= end_day:
            days.append(cursor)
            cursor += timedelta(days=1)

        result: list[dict[str, Any]] = []
        for day in days:
            path = self._day_path(day)
            if not path.exists():
                continue
            conn = self._connect(path)
            try:
                rows = conn.execute(
                    f"""
                    SELECT ts, {c1b}, {c1a}, {c2b}, {c2a}
                    FROM spread_snapshots
                    WHERE symbol = ? AND ts BETWEEN ? AND ?
                    ORDER BY ts
                    """,
                    (symbol, from_sec, to_sec),
                ).fetchall()
            finally:
                conn.close()

            for ts, bid1, ask1, bid2, ask2 in rows:
                values = (bid1, ask1, bid2, ask2)
                if any(v is None or v <= 0 for v in values):
                    continue

                edge_1_to_2 = (bid2 - ask1) / ask1 * 100.0
                edge_2_to_1 = (bid1 - ask2) / ask2 * 100.0

                if edge_1_to_2 >= edge_2_to_1:
                    spread = edge_1_to_2
                    direction = f"LONG {exchange1} / SHORT {exchange2}"
                else:
                    spread = edge_2_to_1
                    direction = f"LONG {exchange2} / SHORT {exchange1}"

                result.append({
                    "ts": datetime.fromtimestamp(ts, tz=timezone.utc).strftime(
                        "%Y-%m-%dT%H:%M:%SZ"
                    ),
                    "spread_pct": round(spread, 6),
                    "direction": direction,
                })

        if interval_seconds and interval_seconds > 1:
            # Downsample after reading. This keeps the 1-second database intact.
            bucketed: dict[int, list[dict[str, Any]]] = {}
            for item in result:
                ts = int(datetime.fromisoformat(
                    item["ts"].replace("Z", "+00:00")
                ).timestamp())
                bucket = ts - (ts % interval_seconds)
                bucketed.setdefault(bucket, []).append(item)

            result = [
                {
                    "ts": datetime.fromtimestamp(bucket, tz=timezone.utc).strftime(
                        "%Y-%m-%dT%H:%M:%SZ"
                    ),
                    "spread_pct": round(
                        sum(x["spread_pct"] for x in items) / len(items), 6
                    ),
                    "direction": items[-1]["direction"],
                }
                for bucket, items in sorted(bucketed.items())
            ]

        return result
