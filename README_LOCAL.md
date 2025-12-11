# Cryptofeed Quickstart & Code Map

This repository is a streaming data client that connects to many cryptocurrency exchanges, normalizes their payloads, and forwards them to your callbacks or a storage backend. Use this file as a working orientation guide alongside the existing `README.md`.

## Architecture At A Glance
- Feed lifecycle: `cryptofeed.feedhandler.FeedHandler` (`feedhandler.py`) bootstraps logging, event loop (optionally uvloop), signal handling, and starts each configured feed.
- Exchange adapters: Every class in `cryptofeed.exchanges/` customizes subscriptions/message parsing while inheriting the core logic in `cryptofeed.feed.Feed` (`feed.py`), which sets up websocket/HTTP connections, timeout/retry settings, and channel-to-callback wiring.
- Connections: `cryptofeed.connection` plus `cryptofeed.connection_handler.ConnectionHandler` handle websocket/REST clients, pings, reconnection backoff, and timeout watchers.
- Callbacks: `cryptofeed.callback.Callback` wraps your handlers so both sync and async call sites are supported. Normalized event objects (trade/ticker/book/etc.) are passed into these callbacks.
- Aggregation: `cryptofeed.nbbo.NBBO` computes synthetic National Best Bid/Offer streams across multiple exchanges.
- Backends: Writers in `cryptofeed/backends/` push updates to Redis, Kafka, MongoDB, PostgreSQL, InfluxDB, sockets, etc.; you pass them in place of or in addition to your own callbacks.

## Repository Layout Highlights
- `cryptofeed/feedhandler.py` – orchestrates feeds, signal handling, loop shutdown, and raw data capture.
- `cryptofeed/feed.py` – base feed class managing subscriptions, connection handlers, depth trimming, checksum/sequence checks, and callback dispatch.
- `cryptofeed/exchanges/` – one adapter per exchange; uses shared channel constants from `cryptofeed/defines.py`.
- `cryptofeed/backends/` – pluggable output writers.
- `cryptofeed/config.py` – YAML/dict config loader; honors `CRYPTOFEED_CONFIG` env var.
- `examples/` – runnable demos (basic, NBBO, authenticated, backends, throttling, playback).
- `config.yaml` – example configuration including API key placeholders and logging defaults.
- `tests/` – unit tests for core pieces like callbacks, connections, and symbol helpers.

## Configuration Basics
- Default logging goes to `feedhandler.log` at WARNING level; override via a YAML file (see `config.yaml`) or pass a dict to `FeedHandler(config=...)`.
- Environment variable support: `CRYPTOFEED_CONFIG=/full/path/to/config.yaml` makes the handler load that file automatically.
- Sensitive data (API keys/secrets/passphrases) live in your config file; leave them `null` for public-only feeds.

## Running A Demo
1) Python 3.8+ recommended. Create a virtualenv:
   ```bash
   python -m venv .venv
   source .venv/bin/activate
   ```
2) Install in editable mode (pulls core, not optional backends):
   ```bash
   pip install -e .
   ```
   For all optional backend deps, use `pip install ".[all]"`.
3) Run the basic stream demo (uses public data; some feeds are commented out to limit load):
   ```bash
   python examples/demo.py
   ```
   You should see ticker/trade/book prints and a `demo.log` file in the repo.
4) Other useful demos:
   - NBBO aggregation: `python examples/demo_nbbo.py`
   - Backend writers (Redis/Kafka/Postgres/etc.): e.g., `python examples/demo_redis.py`
   - Authenticated flows (requires keys in your config): see `examples/demo_*_authenticated.py`

## Minimal Usage Pattern
```python
from cryptofeed import FeedHandler
from cryptofeed.defines import TRADES, L2_BOOK
from cryptofeed.exchanges import Coinbase

async def handle_trade(trade, receipt_ts):
    print("Trade", trade)

fh = FeedHandler(config="config.yaml")         # or a dict
fh.add_feed(Coinbase(symbols=["BTC-USD"], channels=[TRADES, L2_BOOK],
                     callbacks={TRADES: handle_trade}))
fh.run()
```

## Extending Or Debugging
- To add a new exchange, subclass `Feed` (or an exchange mixin) in `cryptofeed/exchanges/`, implement subscription building, message parsing, and normalized callbacks.
- Enable asyncio debug with `PYTHONASYNCIODEBUG=1` and temporarily turn on loop debug in `FeedHandler.run`.
- Use `config.log.disabled: true` to silence logs during experiments, or bump `log.level` to `DEBUG` when troubleshooting connections.
