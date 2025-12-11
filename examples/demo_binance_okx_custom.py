import atexit
import asyncio
import csv
import sqlite3
from collections import deque
from pathlib import Path

from cryptofeed.exchanges import OKX

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except Exception:  # optional dependency
    pa = pq = None


OUTPUT_DIR = Path(__file__).resolve().parent.parent / "sample_data"
OUTPUT_DIR.mkdir(exist_ok=True)

CSV_PATH = OUTPUT_DIR / "okx_custom_candles.csv"
PARQUET_PATH = OUTPUT_DIR / "okx_custom_candles.parquet"
SQLITE_PATH = OUTPUT_DIR / "okx_custom_candles.sqlite"

PUBSUB_BUFFER = deque(maxlen=10_000)
SQLITE_CONN = sqlite3.connect(SQLITE_PATH)
SQLITE_CONN.execute(
    """
    CREATE TABLE IF NOT EXISTS candles (
        exchange TEXT,
        symbol TEXT,
        start REAL,
        stop REAL,
        interval TEXT,
        trades INTEGER,
        open TEXT,
        close TEXT,
        high TEXT,
        low TEXT,
        volume TEXT,
        closed INTEGER,
        timestamp REAL
    )
    """
)
SQLITE_CONN.commit()

_parquet_writer = None


def _ensure_parquet_writer(schema):
    global _parquet_writer
    if _parquet_writer is None and pq is not None:
        _parquet_writer = pq.ParquetWriter(PARQUET_PATH, schema)


@atexit.register
def _cleanup():
    global _parquet_writer
    if _parquet_writer is not None:
        _parquet_writer.close()
        _parquet_writer = None
    SQLITE_CONN.close()


async def fetch_candles_all():
    ex = OKX()
    try:
        candle_generator = ex.candles('BTC-USDT', interval='1m')
        async for batch in candle_generator:   # 每个 batch 最多 300 条
            print(f"got batch size: {len(batch)}")
            store_candles(batch)
    finally:
        await ex.shutdown()


def store_candles(batch):
    if not batch:
        return

    rows = [c.to_dict(numeric_type=str) for c in batch]

    write_header = not CSV_PATH.exists()
    with CSV_PATH.open("a", newline="") as fp:
        writer = csv.DictWriter(fp, fieldnames=rows[0].keys())
        if write_header:
            writer.writeheader()
        writer.writerows(rows)

    if pq is not None:
        table = pa.Table.from_pylist(rows)
        _ensure_parquet_writer(table.schema)
        _parquet_writer.write_table(table)

    SQLITE_CONN.executemany(
        """
        INSERT INTO candles (exchange, symbol, start, stop, interval, trades, open, close, high, low, volume, closed, timestamp)
        VALUES (:exchange, :symbol, :start, :stop, :interval, :trades, :open, :close, :high, :low, :volume, :closed, :timestamp)
        """,
        rows,
    )
    SQLITE_CONN.commit()

    PUBSUB_BUFFER.extend(rows)
    if len(PUBSUB_BUFFER) < 5:
        print("sample candle:", rows[0])


async def main():
    await fetch_candles_all()


if __name__ == "__main__":
    asyncio.run(main())
