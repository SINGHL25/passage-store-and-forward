# Passage Store-and-Forward

**A disk-backed FIFO queue for roadside passage records. Survives power cuts, buffers through outages, and never bills a driver twice.**

A camera on a pole produces passage records continuously and must deliver every one to a central system that isn't always reachable. The link drops. The power fails. Nothing may be lost, and nothing may be duplicated — because a duplicate passage record is a second bill for the same journey.

![Python](https://img.shields.io/badge/python-3.12-3776AB)
![Tests](https://img.shields.io/badge/tests-22%20passing-2da44e)
![Dependencies](https://img.shields.io/badge/dependencies-none-6e7781)

---

## The 30-second version

| | |
|---|---|
| **Problem** | Store-and-forward looks trivial until you write down what "exactly once" actually costs on an unreliable link. |
| **Solution** | At-least-once delivery + content-derived record IDs = exactly-once *processing*. Strict FIFO. SQLite for crash durability. Explicit, counted retention expiry. |
| **Result** | 22 tests covering the failure modes that matter: lost acks, mid-write power loss, crash replay, 72-hour outage, maintenance mode. Zero dependencies. |
| **Stack** | Python 3.12 · SQLite (WAL, `synchronous=FULL`) · pytest |

---

## Exactly-once, honestly

There is **no such thing as exactly-once delivery** over an unreliable network. FLP and the two generals problem both say so, and no amount of engineering repeals them. What you can build is:

```
at-least-once delivery  +  idempotent receipt  =  exactly-once processing
```

Every record carries a stable ID derived from a SHA-256 of its content — not a UUID, not an autoincrement. If the ack is lost, the record is re-sent and the receiver recognises it. **Duplicates happen on the wire; they do not happen in the database.** That distinction is the entire design.

It's also what makes crash recovery safe: a station that replays its last few captures on boot regenerates identical IDs, and `enqueue()` returns `False` instead of creating a duplicate.

```mermaid
sequenceDiagram
    participant C as Camera
    participant Q as Queue (SQLite)
    participant U as Upstream

    C->>Q: enqueue(record) — id = sha256(content)
    Note over Q: durable commit before ack
    Q->>Q: peek(1) — never pop
    Q->>U: deliver
    U--xQ: ack LOST in transit
    Q->>Q: nack → attempts++, stays at head
    Q->>U: re-deliver (same id)
    U->>U: already seen this id → discard
    U->>Q: ack
    Q->>Q: mark delivered
```

---

## Design decisions worth defending

**Peek, never pop.** Nothing leaves the queue until the far end confirms. If the process dies between taking a record off the queue and getting it onto the wire, a pop-based queue has silently lost a passage.

**Strict FIFO, head-of-line blocking on purpose.** A failed delivery blocks the head rather than being skipped. Passage records feed a charging engine that applies time-window rules — delivering yesterday's passage after today's can change the charge. This trades throughput for correctness, and a visible head-of-line block is diagnosable in a way a silently reordered stream is not.

**SQLite, not an append-only file.** The reason matters at 3am on a pole: a power cut mid-write must not corrupt the queue. SQLite gives durable atomic commits, survives a hard kill, and ships on every Linux box. A hand-rolled log needs fsync discipline, crash recovery and compaction — three chances to be subtly wrong for no gain.

**Expiry is counted, never silent.** A station with 72 hours of storage and a 4-day outage *will* lose data. No design avoids that; designs only hide it. So expiry increments a counter and `stats().expired_total` reports it. "We lost 1,412 passages during the outage" is a number someone can act on. Silence is something someone discovers in reconciliation, three months later.

---

## Operating modes

```mermaid
stateDiagram-v2
    [*] --> Operational
    Operational: capture · persist · forward
    Maintenance: capture · persist · NO forward
    Suspend: no capture · preserve existing

    Operational --> Maintenance: technician on site
    Maintenance --> Operational: work complete
    Operational --> Suspend: prepare shutdown
    Suspend --> Operational: restart
```

The modes exist to make maintenance safe. A technician must be able to stop a station talking upstream without losing the records it captures meanwhile. `SUSPEND` **raises** on `enqueue()` rather than accepting and discarding — a queue that silently swallows writes is worse than one that refuses them.

---

## Run it

```python
from psf.queue import Record, StoreAndForwardQueue

q = StoreAndForwardQueue("station.db", retention=timedelta(hours=72))
q.enqueue(Record.make("ST-01", datetime.now(UTC), {"vrm": "AB12CDE"}))

for r in q.peek(10):
    if upstream.deliver(r):
        q.ack(r.record_id)
    else:
        q.nack(r.record_id)   # stays at head, retried next cycle

q.expire(datetime.now(UTC))   # returns count of records lost to retention
q.stats()                     # pending, backlog_age, expired_total
```

```bash
pip install -e '.[dev]'
pytest          # 22 passed
```

## What's not here

- **No transport.** Delivery is your `upstream.deliver()`. This is the queue, not the client.
- **No receiver.** The idempotency check lives at the far end; this guarantees a stable ID for it to check against.
- **No backpressure.** A real roadside feed is a firehose and the disk is finite. Retention is the only pressure valve implemented.

## Sources

Original work. See [docs/SOURCE-POLICY.md](docs/SOURCE-POLICY.md).

## Licence

MIT
