"""Utilities for pulling live price data from the CoinGecko API."""
from __future__ import annotations

from datetime import datetime, timezone
import json
from typing import Dict, List, Sequence
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from .local_broker import LocalKafkaBroker

COINGECKO_URL = "https://api.coingecko.com/api/v3/simple/price"


class CoinGeckoProducer:
    """Fetches cryptocurrency prices and publishes them to a broker."""

    def __init__(
        self,
        broker: LocalKafkaBroker,
        topic: str,
        coin_ids: Sequence[str],
        vs_currency: str = "usd",
        request_timeout: int = 10,
    ) -> None:
        self.broker = broker
        self.topic = topic
        self.coin_ids = list(coin_ids)
        self.vs_currency = vs_currency
        self.request_timeout = request_timeout

    def fetch_prices(self) -> Dict[str, Dict[str, float]]:
        """Request live prices from CoinGecko."""

        params = urlencode(
            {
                "ids": ",".join(self.coin_ids),
                "vs_currencies": self.vs_currency,
            }
        )
        request = Request(
            f"{COINGECKO_URL}?{params}",
            headers={"Accept": "application/json"},
        )
        try:
            with urlopen(request, timeout=self.request_timeout) as response:
                payload = response.read().decode("utf-8")
        except URLError:
            return self._fallback_prices()
        return json.loads(payload)

    def _fallback_prices(self) -> Dict[str, Dict[str, float]]:
        """Return deterministic sample data when the API is unreachable."""

        print("Warning: Could not reach CoinGecko API, using offline sample data.")
        base_price = 100.0
        step = 25.0
        prices: Dict[str, Dict[str, float]] = {}
        for index, coin_id in enumerate(self.coin_ids):
            prices[coin_id] = {self.vs_currency: base_price + step * index}
        return prices

    def publish(self) -> List[Dict[str, object]]:
        """Fetch prices and publish messages to the broker.

        Returns the list of messages written to the broker to simplify
        testing and debugging.
        """

        prices = self.fetch_prices()
        published: List[Dict[str, object]] = []
        timestamp = datetime.now(timezone.utc).isoformat()

        for coin_id in self.coin_ids:
            price = prices.get(coin_id, {}).get(self.vs_currency)
            if price is None:
                continue
            message = {
                "coin_id": coin_id,
                "vs_currency": self.vs_currency,
                "price": float(price),
                "timestamp": timestamp,
            }
            self.broker.produce(self.topic, message)
            published.append(message)

        return published


__all__ = ["CoinGeckoProducer", "COINGECKO_URL"]
