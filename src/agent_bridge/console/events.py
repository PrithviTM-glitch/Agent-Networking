"""Fan-out of live events to every open server-sent-events stream, each with an id, and a bounded ring of recent
events so a client that reconnects with Last-Event-ID misses nothing. Ids are "<epoch>-<n>": the epoch is new for
each console process, so an id from before a restart is never mistaken for one of this run's."""

import collections
import json
import queue
import secrets
import threading

lock = threading.Lock()
streams = set()
# how many recent events a reconnecting client can resume from; past that it gets a reset and refetches /api/state
RING = 2000
EPOCH = secrets.token_hex(4)
ring = collections.deque(maxlen=RING)
last = 0


def push(event):
    """Send event to every stream, as (id, event, data)."""
    global last
    data = json.dumps(event)
    with lock:
        last += 1
        item = (f"{EPOCH}-{last}", event, data)
        ring.append(item)
        for q in list(streams):
            try:
                q.put_nowait(item)
            except queue.Full:
                streams.discard(q)


def number(event_id):
    """This run's sequence number in event_id, or None for another run's id or a malformed one."""
    epoch, _, n = (event_id or "").partition("-")
    return int(n) if epoch == EPOCH and n.isdigit() else None


def subscribe(after=None):
    """A new stream's queue, and what it missed since event id after: the events still in the ring, or None when
    they are gone (an unknown id, another run's, or one older than the ring), in which case the client must refetch.
    Subscribing and reading the ring happen under one lock, so no event is both replayed and queued, or neither."""
    q = queue.Queue(1000)
    with lock:
        streams.add(q)
        if after is None:
            return q, []
        n = number(after)
        oldest = number(ring[0][0]) if ring else last + 1
        if n is None or n > last or n < oldest - 1:
            return q, None
        return q, [item for item in ring if number(item[0]) > n]


def unsubscribe(q):
    with lock:
        streams.discard(q)


def subscribed(q):
    with lock:
        return q in streams


def watching():
    """True while any page has the live stream open."""
    with lock:
        return bool(streams)
