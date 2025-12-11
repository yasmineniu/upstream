import sys
import os

# Add parent directory to path to allow importing from sibling 'models' if running as script
current_dir = os.path.dirname(os.path.abspath(__file__))
stage_a_dir = os.path.dirname(current_dir)
project_root = os.path.dirname(stage_a_dir)
sys.path.append(stage_a_dir)
sys.path.append(project_root)

from cryptofeed import FeedHandler
from cryptofeed.defines import OKX, TRADES, L2_BOOK, TICKER, BINANCE
from collections import defaultdict
from time import time
from order_book import OrderBook
from logging import getLogger
from models.l2_ticker_event import build_compare_event, emit

logger = getLogger(__name__)

# latest state of each symbol: save ticker and l2 info
# to simplify operations with dictionaries by providing a default value for keys that do not yet exist, thereby preventing KeyError exceptions when attempting to access or modify a non-existent key
state = defaultdict(lambda: {"l2": None, "ticker": None})


def _spread(bid, ask):
    if bid is None or ask is None:
        return None
    # OKX price is usually Decimal, here convert to float for printing convenience
    return float(ask - bid)

def _maybe_report(symbol: str):
    """
    If the ticker and l2 of a symbol both have the latest data and are both recent,
    print a comparison line.
    """
    info = state[symbol]
    l2 = info["l2"]
    tk = info["ticker"]

    if not l2 or not tk:
        return

    now = time()
    # only compare the "latest 2 seconds" data, avoid printing too old data
    if now - l2["receipt_ts"] > 2 or now - tk["receipt_ts"] > 2:
        return

    bb_l2 = l2["best_bid"]
    ba_l2 = l2["best_ask"]
    bb_tk = tk["best_bid"]
    ba_tk = tk["best_ask"]
    logger.info(f"{symbol}: {bb_l2} {ba_l2} {bb_tk} {ba_tk}")

    event = build_compare_event(
        symbol,
        bb_l2, ba_l2,
        bb_tk, ba_tk,
        l2["receipt_ts"], tk["receipt_ts"],
        l2["exchange_ts"], tk["exchange_ts"]
    )

    emit(event)


async def handle_l2(book: OrderBook, receipt_timestamp, **kwargs):
    feed = book.exchange
    symbol = book.symbol
    if book.book.bids and len(book.book.bids) > 0:
        # Assumes keys are sorted. If SortedDict is standard, keys are ascending.
        # Best bid is the highest price (last item).
        # Note: order_book.SortedDict.keys() returns a list-like object or list.
        best_bid = book.book.bids.keys()[-1]
    else:
        best_bid = None

    if book.book.asks and len(book.book.asks) > 0:
        # Best ask is the lowest price (first item).
        best_ask = book.book.asks.keys()[0]
    else:
        best_ask = None
    
    state[symbol]["l2"] = {
        "best_bid": best_bid,
        "best_ask": best_ask,
        "receipt_ts": receipt_timestamp,
        "exchange_ts": book.timestamp,
    }
    _maybe_report(symbol)



async def handle_ticker(ticker: Ticker, receipt_timestamp, **kwargs):
    feed = ticker.exchange
    symbol = ticker.symbol

    best_bid = getattr(ticker, "bid", None)
    best_ask = getattr(ticker, "ask", None)
    state[symbol]["ticker"] = {
        "best_bid": best_bid,
        "best_ask": best_ask,
        "receipt_ts": receipt_timestamp,
        "exchange_ts": ticker.timestamp,
    }
    _maybe_report(symbol)


async def handle_trade(trade, receipt_timestamp, **kwargs):
    feed = trade.exchange
    symbol = trade.symbol
    print("TRADE:", feed, symbol, trade.side, trade.price, trade.amount)


def main():
    fh = FeedHandler()
    fh.add_feed(
        OKX,
        symbols=['BTC-USDT', 'ETH-USDT'],
        channels=[TRADES, L2_BOOK, TICKER],
        callbacks={
            TICKER: handle_ticker,
            TRADES: handle_trade,
            L2_BOOK: handle_l2,
        },
    )
    # fh.add_feed(
    #     BINANCE,
    #     symbols=['BTC-USDT', 'ETH-USDT'],
    #     channels=[TRADES, L2_BOOK, TICKER],
    #     callbacks={
    #         TICKER: ticker,
    #         TRADES: handle_trade,
    #         L2_BOOK: handle_l2,
    #     },
    # )
    fh.run()


if __name__ == "__main__":
    main()
