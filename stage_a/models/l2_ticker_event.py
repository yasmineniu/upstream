# import json
# from google.cloud import pubsub_v1

# publisher = pubsub_v1.PublisherClient()
# topic_path = "projects/your-project-id/topics/your-topic-id"
import csv
from pathlib import Path

CSV_PATH = Path("l2_ticker_diff.csv")
CSV_FIELDS = None


def build_compare_event(
    symbol,
    bb_l2, ba_l2,
    bb_tk, ba_tk,
    receipt_ts_l2, receipt_ts_tk,
    exchange_ts_l2, exchange_ts_tk,
):
    event = {
        "ts_local": receipt_ts_l2,
        "symbol": symbol,

        # L2-derived L1
        "bb_l2": float(bb_l2),
        "ba_l2": float(ba_l2),
        "spread_l2": float(ba_l2 - bb_l2),

        # Ticker L1
        "bb_tk": float(bb_tk),
        "ba_tk": float(ba_tk),
        "spread_tk": float(ba_tk - bb_tk),

        "delta_bb": float(bb_tk - bb_l2),
        "delta_ba": float(ba_tk - ba_l2),

        "l2_exchange_ts": exchange_ts_l2,
        "tk_exchange_ts": exchange_ts_tk,
        "l2_receipt_ts": receipt_ts_l2,
        "tk_receipt_ts": receipt_ts_tk,

        "lat_l2": float(receipt_ts_l2 - exchange_ts_l2) if exchange_ts_l2 else None,
        "lat_tk": float(receipt_ts_tk - exchange_ts_tk) if exchange_ts_tk else None,
    }
    return event

# def emit(event):
#     publisher.publish(topic_path, json.dumps(event).encode())


def emit(event: dict):
    global CSV_FIELDS

    write_header = not CSV_PATH.exists()
    with CSV_PATH.open("a", newline="") as f:
        if CSV_FIELDS is None:
            CSV_FIELDS = list(event.keys())

        writer = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        if write_header:
            writer.writeheader()
        writer.writerow(event)