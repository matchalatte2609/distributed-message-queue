"""Topic registry, message delivery, and the replay cache."""

import logging
from collections import deque
from typing import Any, Deque, Dict, Optional, Protocol, Set

logger = logging.getLogger(__name__)

DEFAULT_CACHE_SIZE = 100


class Subscriber(Protocol):
    closed: bool

    def send(self, obj: Dict[str, Any]) -> bool: ...


class Broker:
    """Single-node pub/sub state machine.

    All methods are synchronous and must run on the event-loop thread.
    Delivery never blocks on socket I/O: subscribers expose a non-blocking
    send() backed by their own bounded outbound queue.
    """

    def __init__(self, cache_size: int = DEFAULT_CACHE_SIZE):
        self._cache_size = cache_size
        self._subscribers: Dict[str, Set[Subscriber]] = {}
        self._rotation: Dict[str, Deque[Subscriber]] = {}
        self._topics_of: Dict[Subscriber, Set[str]] = {}
        self._caches: Dict[str, Deque[Dict[str, Any]]] = {}
        self._next_index: Dict[str, int] = {}

    def subscribe(
        self,
        subscriber: Subscriber,
        topic: str,
        last_seen: int = -1,
        replay: bool = True,
    ) -> None:
        subs = self._subscribers.setdefault(topic, set())
        if subscriber not in subs:
            subs.add(subscriber)
            self._rotation.setdefault(topic, deque()).append(subscriber)
            self._topics_of.setdefault(subscriber, set()).add(topic)
        if replay:
            self._replay(subscriber, topic, last_seen)

    def unsubscribe(self, subscriber: Subscriber, topic: str) -> bool:
        subs = self._subscribers.get(topic)
        if subs is None or subscriber not in subs:
            return False
        subs.remove(subscriber)
        self._rotation[topic].remove(subscriber)
        if not subs:
            del self._subscribers[topic]
            del self._rotation[topic]
        topics = self._topics_of[subscriber]
        topics.discard(topic)
        if not topics:
            del self._topics_of[subscriber]
        return True

    def remove_subscriber(self, subscriber: Subscriber) -> None:
        for topic in list(self._topics_of.get(subscriber, ())):
            self.unsubscribe(subscriber, topic)

    def publish(self, cmd: Dict[str, Any]) -> None:
        topic = cmd["topic"]
        cmd["index"] = self._next_index.get(topic, 0)
        self._next_index[topic] = cmd["index"] + 1
        cache = cmd.get("cache", True)
        if cmd["delivery"] == "all":
            targets = list(self._subscribers.get(topic, ()))
        else:
            target = self._pick_round_robin(topic)
            if target is None:
                # No live consumer: leave the message in the cache so the
                # next subscriber picks it up (work-queue behavior).
                targets = []
            else:
                targets = [target]
                cache = False
        if cache:
            self._cache(topic, cmd)
        for target in targets:
            target.send(cmd)

    def _pick_round_robin(self, topic: str) -> Optional[Subscriber]:
        rotation = self._rotation.get(topic)
        if not rotation:
            return None
        # Skip subscribers whose connection died but whose cleanup hasn't
        # run yet; their message would otherwise be silently dropped.
        for _ in range(len(rotation)):
            rotation.rotate(-1)
            candidate = rotation[-1]
            if not candidate.closed:
                return candidate
        return None

    def _cache(self, topic: str, msg: Dict[str, Any]) -> None:
        cache = self._caches.get(topic)
        if cache is None:
            cache = self._caches[topic] = deque(maxlen=self._cache_size)
        cache.append(msg)

    def _replay(self, subscriber: Subscriber, topic: str, last_seen: int) -> None:
        cache = self._caches.get(topic)
        if not cache:
            return
        # 'all' messages stay cached for later subscribers; 'one' messages
        # are consumed by the first replay that delivers them.
        kept: Deque[Dict[str, Any]] = deque(maxlen=self._cache_size)
        for msg in cache:
            if msg["index"] > last_seen:
                subscriber.send(msg)
                if msg["delivery"] == "all":
                    kept.append(msg)
            else:
                kept.append(msg)
        if kept:
            self._caches[topic] = kept
        else:
            del self._caches[topic]
