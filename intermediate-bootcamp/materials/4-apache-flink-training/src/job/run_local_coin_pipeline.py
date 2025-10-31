"""Run the local CoinGecko pipeline without external Kafka services."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Sequence

# Ensure the kafka/ and flink/ packages are importable when the script is run
# directly via ``python run_local_coin_pipeline.py``.
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

from kafka.coin_gecko_producer import CoinGeckoProducer
from kafka.local_broker import LocalKafkaBroker
from flink.local_coin_gecko_job import LocalFlinkCoinGeckoJob

DEFAULT_TOPIC = "coingecko-prices"
DEFAULT_COIN_IDS: Sequence[str] = ("bitcoin", "ethereum", "solana")


def main(coin_ids: Sequence[str] = DEFAULT_COIN_IDS, vs_currency: str = "usd") -> None:
    broker = LocalKafkaBroker()
    producer = CoinGeckoProducer(broker, DEFAULT_TOPIC, coin_ids, vs_currency)
    published_messages = producer.publish()

    job = LocalFlinkCoinGeckoJob(broker, DEFAULT_TOPIC)
    aggregates = job.run()

    print("Fetched messages:")
    for message in published_messages:
        print(f"  - {message['coin_id']} price: {message['price']} {message['vs_currency']} at {message['timestamp']}")

    if not aggregates:
        print("No messages were available for aggregation.")
        return

    print("\nAggregated statistics:")
    for aggregate in aggregates:
        print(
            "  - {coin}: min={min_price:.4f} {cur}, max={max_price:.4f} {cur}, "
            "avg={avg_price:.4f} {cur} over {count} observations".format(
                coin=aggregate.coin_id,
                min_price=aggregate.min_price,
                max_price=aggregate.max_price,
                avg_price=aggregate.avg_price,
                cur=aggregate.vs_currency,
                count=aggregate.observations,
            )
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the local CoinGecko demo pipeline.")
    parser.add_argument(
        "coins",
        nargs="*",
        default=list(DEFAULT_COIN_IDS),
        help="CoinGecko asset ids to track (default: bitcoin ethereum solana)",
    )
    parser.add_argument(
        "--currency",
        default="usd",
        help="Fiat currency to request from the CoinGecko API (default: usd)",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    main(args.coins, args.currency)
