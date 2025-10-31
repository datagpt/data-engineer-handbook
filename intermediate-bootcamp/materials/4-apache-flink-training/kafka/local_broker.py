"""Lightweight Kafka-like broker for local development.

This module implements an in-memory message broker that mimics the
minimal subset of Kafka functionality required for the demo pipeline.
It is *not* a drop-in replacement for a full Kafka deployment; the
focus is on demonstrating how producers and consumers interact without
external infrastructure.
"""
from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass
from threading import Lock
from typing import Deque, DefaultDict, Dict, Iterable, Iterator, List


@dataclass
class Message:
    """A minimal representation of a Kafka message."""

    topic: str
    value: Dict[str, object]


class LocalKafkaBroker:
    """Thread-safe, in-memory broker used to simulate Kafka locally.

    The broker keeps per-topic queues of messages. Producers append to a
    topic using :meth:`produce`, while consumers iterate over
    :meth:`consume` to retrieve messages in FIFO order. Because the broker
    stores everything in memory it should only be used for local demos or
    unit tests.
    """

    def __init__(self) -> None:
        self._topics: DefaultDict[str, Deque[Message]] = defaultdict(deque)
        self._lock = Lock()

    def produce(self, topic: str, value: Dict[str, object]) -> Message:
        """Publish a message to a topic and return the stored message."""

        message = Message(topic=topic, value=value)
        with self._lock:
            self._topics[topic].append(message)
        return message

    def consume(self, topic: str) -> Iterator[Message]:
        """Yield all currently available messages for *topic*.

        Consumers obtain a snapshot of the current queue to avoid holding
        the internal lock for extended periods. This method yields messages
        in the order they were produced.
        """

        with self._lock:
            snapshot: List[Message] = list(self._topics[topic])
            self._topics[topic].clear()

        for message in snapshot:
            yield message

    def drain(self, topic: str) -> Iterable[Message]:
        """Remove and return all stored messages for *topic*.

        This helper is convenient when a consumer wants to retrieve and
        inspect all messages at once instead of iterating lazily.
        """

        return list(self.consume(topic))


__all__ = ["LocalKafkaBroker", "Message"]
