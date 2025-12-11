import asyncio
from cryptofeed.exchanges import OKX

async def fetch_candles_all():
    ex = OKX()
    try:
        # OKX 的 REST 只实现了 candles (参见 OKXRestMixin.rest_channels)
        # info = ex.info()
        # print("REST methods:", info.get('channels', {}).get('rest'))

        # candles() 是一个 async generator，每次 yield 最多 300 条
        candle_generator = ex.candles('BTC-USDT', interval='1m')
        async for batch in candle_generator:   # 每个 batch 最多 300 条
            print(f"got batch size: {len(batch)}")
            # 在这里调用你自己的存储函数
            store_candles(batch)
    finally:
        # 确保关闭底层 aiohttp session，避免 “coroutine was never awaited” 警告
        await ex.shutdown()

def store_candles(batch):
    # TODO: 写入 CSV / gcp
    # 这里先简单 print，之后你可以换成写文件或发消息
    for c in batch[:3]:
        print("example candle:", c)

async def main():
    # 先用 REST 拉一次 snapshot
    await fetch_candles_all()


if __name__ == "__main__":
    asyncio.run(main())



#TODO: websocket 再用 FeedHandler 跑 WebSocket（TRADES + L2_BOOK）