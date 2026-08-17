# SQLite history

History is stored once per second independently of `PRICE_UPDATE_INTERVAL`.

Settings in `.env`:

```env
HISTORY_ENABLED=true
HISTORY_INTERVAL=1
HISTORY_RETENTION_DAYS=7
HISTORY_DB_PATH=data/history_sqlite
```

One SQLite file is created per UTC day:
`data/history_sqlite/history_YYYYMMDD.db`

Each row stores bid/ask for all seven exchanges for one symbol. This lets the GUI select any two exchanges later without storing 21 separate pairwise rows.

Files older than the retention period are deleted automatically.
