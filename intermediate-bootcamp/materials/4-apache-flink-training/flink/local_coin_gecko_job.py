"""Local Flink-style aggregation for CoinGecko price messages."""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from statistics import mean
from typing import Dict, Iterable, List

from kafka.local_broker import LocalKafkaBroker, Message


@dataclass
class AggregatedPrice:
    coin_id: str
    vs_currency: str
    min_price: float
    max_price: float
    avg_price: float
    observations: int


class LocalFlinkCoinGeckoJob:
    """Consume messages from the broker and compute basic statistics."""

    def __init__(self, broker: LocalKafkaBroker, topic: str) -> None:
        self.broker = broker
        self.topic = topic

    def read_messages(self) -> List[Message]:
        """Read all available messages from the configured topic."""

        return list(self.broker.consume(self.topic))

    def aggregate(self, messages: Iterable[Message]) -> List[AggregatedPrice]:
        """Aggregate price statistics by coin and currency."""

        grouped: Dict[str, List[float]] = defaultdict(list)
        currency_per_coin: Dict[str, str] = {}

        for message in messages:
            value = message.value
            coin_id = str(value.get("coin_id"))
            currency = str(value.get("vs_currency"))
            price = float(value.get("price", 0.0))
            grouped[coin_id].append(price)
            currency_per_coin[coin_id] = currency

        aggregates: List[AggregatedPrice] = []
        for coin_id, prices in grouped.items():
            aggregates.append(
                AggregatedPrice(
                    coin_id=coin_id,
                    vs_currency=currency_per_coin.get(coin_id, "usd"),
                    min_price=min(prices),
                    max_price=max(prices),
                    avg_price=mean(prices),
                    observations=len(prices),
                )
            )

        return aggregates

    def run(self) -> List[AggregatedPrice]:
        """Fetch messages from the broker and return aggregated results."""

        messages = self.read_messages()
        return self.aggregate(messages)


__all__ = ["AggregatedPrice", "LocalFlinkCoinGeckoJob"]
