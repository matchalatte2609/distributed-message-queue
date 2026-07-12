# Wire protocol

One JSON object per line. The broker terminates lines with `\r\n` and
accepts any `\n`-terminated input. Lines longer than the broker's
`--max-line` (default 64 KiB) are discarded with an error reply; framing
resumes at the next line. A bare `quit` line closes the connection.

Unknown fields are rejected. Every command receives exactly one reply, in
order:

```json
{"success": true}
{"success": false, "reason": "..."}
```

## subscribe

```json
{"command": "subscribe", "topic": "news", "last_seen": 3, "cache": true}
```

| field | type | required | meaning |
|---|---|---|---|
| `topic` | string | yes | topic to subscribe to |
| `last_seen` | int | no | highest `index` already seen; replay starts after it (default `-1` = everything cached) |
| `cache` | bool | no | `false` skips replay entirely (default `true`) |

The success reply comes first, followed by replayed messages, followed by
live messages as they arrive.

## unsubscribe

```json
{"command": "unsubscribe", "topic": "news"}
```

Fails with a reason if the connection is not subscribed to the topic.

## send

```json
{"command": "send", "topic": "news", "msg": "payload", "delivery": "all", "cache": true}
```

| field | type | required | meaning |
|---|---|---|---|
| `topic` | string | yes | destination topic |
| `msg` | string | yes | opaque payload (put JSON inside it if you need structure) |
| `delivery` | string | yes | `"all"` fans out to every subscriber; `"one"` goes to a single subscriber, round-robin |
| `cache` | bool | no | `false` exempts the message from the replay cache (default `true`) |

The broker assigns each message a per-topic monotonically increasing
`index` and forwards the full command object to subscribers:

```json
{"command": "send", "topic": "news", "msg": "payload", "delivery": "all", "index": 7}
```

## Delivery and caching semantics

- `all`: delivered to every current subscriber and cached (unless
  `cache: false`). The cache holds the most recent `--cache-size`
  messages per topic.
- `one`: delivered to exactly one subscriber, chosen round-robin. If a
  consumer received it, it is **not** cached. If no consumer was
  available, it is cached and handed to the first subscriber that
  replays the topic — then removed, so each `one` message is delivered
  at most once.

## Limits and disconnects

- Messages over `--max-line` bytes are rejected; the connection survives.
- Each connection may buffer at most `--max-queue` outbound messages on
  the broker. A consumer that stops reading long enough to fill its queue
  is disconnected (slow-consumer eviction). Delivery is at-most-once;
  reconnect with `last_seen` to catch up on cached messages.
