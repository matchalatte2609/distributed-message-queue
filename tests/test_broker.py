"""Integration tests driving a real broker over real TCP sockets."""

import asyncio
import json

import pytest
import pytest_asyncio

from mqserver.client import MQClient, MQError
from mqserver.server import MQServer


async def start_server(**kwargs):
    mq = MQServer(**kwargs)
    srv = await mq.start("127.0.0.1", 0)
    port = srv.sockets[0].getsockname()[1]
    return mq, srv, port


@pytest_asyncio.fixture
async def server():
    mq, srv, port = await start_server()
    yield "127.0.0.1", port
    srv.close()
    await srv.wait_closed()


@pytest_asyncio.fixture
async def connect(server):
    host, port = server
    clients = []

    async def _connect():
        client = await MQClient.connect(host, port)
        clients.append(client)
        return client

    yield _connect
    for client in clients:
        await client.close()


async def test_publish_fanout(connect):
    sub1, sub2, pub = await connect(), await connect(), await connect()
    await sub1.subscribe("news")
    await sub2.subscribe("news")
    await pub.publish("news", "hello")
    for sub in (sub1, sub2):
        message = await sub.get(timeout=2)
        assert message["msg"] == "hello"
        assert message["topic"] == "news"
        assert message["index"] == 0


async def test_indexes_are_per_topic(connect):
    pub, sub = await connect(), await connect()
    await pub.publish("a", "1")
    await pub.publish("a", "2")
    await pub.publish("b", "1")
    await sub.subscribe("b")
    message = await sub.get(timeout=2)
    assert message["index"] == 0


async def test_delivery_one_round_robin(connect):
    subs = [await connect() for _ in range(3)]
    for sub in subs:
        await sub.subscribe("jobs")
    pub = await connect()
    for i in range(6):
        await pub.publish("jobs", f"job-{i}", delivery="one")
    for sub in subs:
        received = [await sub.get(timeout=2), await sub.get(timeout=2)]
        assert len(received) == 2
        with pytest.raises(asyncio.TimeoutError):
            await sub.get(timeout=0.1)


async def test_replay_with_last_seen(connect):
    pub = await connect()
    for i in range(5):
        await pub.publish("log", f"entry-{i}")
    sub = await connect()
    await sub.subscribe("log", last_seen=1)
    indexes = [(await sub.get(timeout=2))["index"] for _ in range(3)]
    assert indexes == [2, 3, 4]
    with pytest.raises(asyncio.TimeoutError):
        await sub.get(timeout=0.1)
    # 'all' messages stay cached: a fresh subscriber still gets everything
    sub2 = await connect()
    await sub2.subscribe("log", last_seen=-1)
    indexes = [(await sub2.get(timeout=2))["index"] for _ in range(5)]
    assert indexes == [0, 1, 2, 3, 4]


async def test_replayed_one_message_is_consumed(connect):
    pub = await connect()
    await pub.publish("tasks", "orphan-job", delivery="one")
    sub1 = await connect()
    await sub1.subscribe("tasks")
    message = await sub1.get(timeout=2)
    assert message["msg"] == "orphan-job"
    sub2 = await connect()
    await sub2.subscribe("tasks")
    with pytest.raises(asyncio.TimeoutError):
        await sub2.get(timeout=0.1)


async def test_subscribe_without_replay(connect):
    pub = await connect()
    await pub.publish("log", "old news")
    sub = await connect()
    await sub.subscribe("log", replay=False)
    with pytest.raises(asyncio.TimeoutError):
        await sub.get(timeout=0.1)


async def test_uncached_publish_is_not_replayed(connect):
    pub = await connect()
    await pub.publish("log", "ephemeral", cache=False)
    sub = await connect()
    await sub.subscribe("log")
    with pytest.raises(asyncio.TimeoutError):
        await sub.get(timeout=0.1)


async def test_unsubscribe_stops_delivery(connect):
    sub, pub = await connect(), await connect()
    await sub.subscribe("news")
    await sub.unsubscribe("news")
    await pub.publish("news", "hello", cache=False)
    with pytest.raises(asyncio.TimeoutError):
        await sub.get(timeout=0.1)


async def test_unsubscribe_when_not_subscribed_fails_cleanly(connect):
    client = await connect()
    with pytest.raises(MQError):
        await client.unsubscribe("nope")
    # the connection is still usable afterwards
    await client.subscribe("ok")


async def test_disconnected_subscriber_is_skipped(connect):
    sub1, sub2, pub = await connect(), await connect(), await connect()
    await sub1.subscribe("jobs")
    await sub2.subscribe("jobs")
    await sub1.close()
    await asyncio.sleep(0.1)  # let the server reap the dead connection
    await pub.publish("jobs", "job-0", delivery="one")
    await pub.publish("jobs", "job-1", delivery="one")
    messages = [await sub2.get(timeout=2), await sub2.get(timeout=2)]
    assert {m["msg"] for m in messages} == {"job-0", "job-1"}


async def test_malformed_input_keeps_connection_alive(server):
    host, port = server
    reader, writer = await asyncio.open_connection(host, port)
    for bad in (b"this is not json\n", b'{"command": "bogus"}\n', b'{"command": "send"}\n'):
        writer.write(bad)
        reply = json.loads(await asyncio.wait_for(reader.readline(), 2))
        assert reply["success"] is False
    writer.write(b'{"command": "subscribe", "topic": "t"}\n')
    reply = json.loads(await asyncio.wait_for(reader.readline(), 2))
    assert reply["success"] is True
    writer.close()
    await writer.wait_closed()


async def test_oversized_message_gets_error_reply():
    mq, srv, port = await start_server(max_line=1024)
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        payload = b'{"command": "send", "topic": "t", "msg": "' + b"x" * 4096
        writer.write(payload + b'", "delivery": "all"}\n')
        reply = json.loads(await asyncio.wait_for(reader.readline(), 2))
        assert reply["success"] is False
        assert "limit" in reply["reason"]
        # framing recovered: the next command parses normally
        writer.write(b'{"command": "subscribe", "topic": "t"}\n')
        reply = json.loads(await asyncio.wait_for(reader.readline(), 2))
        assert reply["success"] is True
        writer.close()
        await writer.wait_closed()
    finally:
        srv.close()
        await srv.wait_closed()


async def test_slow_consumer_is_dropped_without_stalling_others():
    mq, srv, port = await start_server(cache_size=4, max_queue=8)
    try:
        # A subscriber that never reads its socket
        slow_reader, slow_writer = await asyncio.open_connection("127.0.0.1", port)
        slow_writer.write(b'{"command": "subscribe", "topic": "flood"}\n')
        await slow_writer.drain()

        healthy = await MQClient.connect("127.0.0.1", port)
        await healthy.subscribe("flood")

        total = 500
        payload = "x" * 8192
        pub = await MQClient.connect("127.0.0.1", port)
        for _ in range(total):
            # every publish acks: the stalled consumer never blocks the broker
            await asyncio.wait_for(pub.publish("flood", payload, cache=False), 5)

        received = 0
        while received < total:
            await healthy.get(timeout=5)
            received += 1
        assert received == total

        # the broker dropped the stalled consumer: its socket reaches EOF
        async def read_to_eof():
            try:
                while await slow_reader.read(65536):
                    pass
            except (ConnectionError, OSError):
                pass

        await asyncio.wait_for(read_to_eof(), 10)

        await healthy.close()
        await pub.close()
        slow_writer.close()
        try:
            await slow_writer.wait_closed()
        except (ConnectionError, OSError):
            pass
    finally:
        srv.close()
        await srv.wait_closed()
