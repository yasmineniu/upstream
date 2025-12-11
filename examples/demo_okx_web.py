from cryptofeed import FeedHandler
from cryptofeed.defines import OKX, TRADES, L2_BOOK, TICKER, BINANCE
from collections import defaultdict
from time import time

# 每个 symbol 的最新状态：同时保存 ticker 和 l2 信息
# to simplify operations with dictionaries by providing a default value for keys that do not yet exist, thereby preventing KeyError exceptions when attempting to access or modify a non-existent key
state = defaultdict(lambda: {"l2": None, "ticker": None})


def _spread(bid, ask):
    if bid is None or ask is None:
        return None
    # OKX price 通常是 Decimal，这里转 float 方便打印
    return float(ask - bid)

def _maybe_report(symbol: str):
    """
    如果某个 symbol 的 ticker 和 l2 都有最新数据，并且都比较新，
    就打印一行对比信息。
    """
    info = state[symbol]
    l2 = info["l2"]
    tk = info["ticker"]

    if not l2 or not tk:
        return

    now = time()
    # 只对比“最近 2 秒内收到的”数据，避免打印太旧的
    if now - l2["receipt_ts"] > 2 or now - tk["receipt_ts"] > 2:
        return

    bb_l2 = l2["best_bid"]
    ba_l2 = l2["best_ask"]
    bb_tk = tk["best_bid"]
    ba_tk = tk["best_ask"]

    spread_l2 = _spread(bb_l2, ba_l2)
    spread_tk = _spread(bb_tk, ba_tk)

    # 简单的延迟估计（本地收到时间 - 交易所事件时间）
    lat_l2 = l2["receipt_ts"] - l2["exchange_ts"] if l2["exchange_ts"] else None
    lat_tk = tk["receipt_ts"] - tk["exchange_ts"] if tk["exchange_ts"] else None

    print(
        f"[{symbol}]",
        f"L2 bb/ba={bb_l2} / {ba_l2}, spread={spread_l2}",
        f"| TICKER bb/ba={bb_tk} / {ba_tk}, spread={spread_tk}",
        f"| latency_l2={lat_l2:.3f}s" if lat_l2 is not None else "",
        f"latency_tk={lat_tk:.3f}s" if lat_tk is not None else "",
    )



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
