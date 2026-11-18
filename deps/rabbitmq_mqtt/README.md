# RabbitMQ MQTT Plugin

## Getting Started

This is an MQTT plugin for RabbitMQ.

The plugin is included in the RabbitMQ distribution.  To enable
it, use [rabbitmq-plugins](https://www.rabbitmq.com/man/rabbitmq-plugins.1.man.html):

    rabbitmq-plugins enable rabbitmq_mqtt

Default port used by the plugin is `1883`.

## Documentation

[MQTT plugin documentation](https://www.rabbitmq.com/mqtt.html) is available
from rabbitmq.com.

## Retained Messages

Each node runs a retainer process per virtual host. It orders retained writes
per topic, enforces the quotas below and serves retained lookups and replay.
`mqtt.retained_message_store` selects the store backend, DETS by default (see
[Store Backends](#store-backends)). If the store cannot start, the retainer
retries every five seconds. Meanwhile it holds retained writes, reads and purges
until the next attempt, which serves them or fails them. Other MQTT traffic of
the virtual host is not affected.

### Quotas

`mqtt.retained_message_store.max_messages` (default 100000) and
`mqtt.retained_message_store.max_size_bytes` (default 1 GiB) limit the retained
messages of each virtual host; `infinity` disables a limit. A write that would
exceed a limit is rejected with `quota_exceeded`. Deletions are exempt from these
quotas but still subject to the write admission limits below. The retainer uses
`mc_mqtt:size/1` to estimate how much a write adds to the store. DETS reports
file size and ETS reports table memory as current usage.

Quota checks use the backend's usage counters and the retainer's reservations
for writes in progress, without scanning messages. With a replicated backend,
the counters reflect what the local replica has applied, so concurrent writes on
several nodes can exceed the limits. When usage cannot be read, writes that need
a quota check are rejected. Deletions, and all writes when both limits are
`infinity`, do not read usage.

### Write admission

Each node limits outstanding retained writes per virtual host to
`mqtt.retained_message_store.max_in_flight` (default 10000) and
`mqtt.retained_message_store.max_in_flight_bytes` (default 64 MiB). These
limits cover requests held during store startup, queued writes and writes
awaiting a definitive backend result. Excess writes are rejected as overloaded.
Bytes count the topic key and the serialized message.

A QoS 1 retained publish waits for the store and the subscriber queues before
the broker sends PUBACK. The default DETS store syncs once per batch containing
a successful QoS 1 write, including deletion by empty payload. MQTT 5 publishers
receive a negative PUBACK on failure. MQTT 3.x publishers receive PUBACK when
only the retained update was rejected for quota or overload, since the message
was delivered and a resend would be rejected again. Other store failures
disconnect them.

If a retained write times out after 30 seconds, the retainer reports a store
failure. If the write may still take effect, the retainer keeps its quota
reservation and delays later writes to the same topic until the outcome is known.

A connection pauses socket reads when it has 32 or more outstanding retained
writes, including QoS 0, and resumes when the count drops below 32. A
publisher that sends retained messages faster than the store writes them is
slowed down this way.

These rules apply to every backend, the default DETS store included. Before
them, the connection handed a retained write to the retainer without waiting
for a result: PUBACK waited only for the subscriber queues, and a write rejected
by a quota was only logged.

### Replay

`mqtt.retained_message_store.replay_limit` limits the number of retained messages
enqueued per subscription replay, across all pages. It defaults to `10000`;
`infinity` removes the count limit and `0` disables retained replay. Each topic
filter has its own limit, including when an existing subscription requests replay
again. Expired messages skipped before enqueueing do not count. The live
subscription stays active when replay reaches the limit. Backend `fetch_limit`
settings only limit individual pages.

Retained replay enqueues successive pages without waiting for queue depth or
client acknowledgements. Queue credit flow applies throughout replay. A memory
alarm pauses the next fetch while allowing an already fetched page to drain.
A disk alarm also pauses enqueueing.

A QoS 0 subscription of a clean session is served by the QoS 0 queue type,
which drops messages, retained ones included, when the connection's mailbox
exceeds `mqtt.mailbox_soft_limit` and its socket is busy. A subscriber that needs
every matching retained message should subscribe with QoS 1.

### Replay Order

Replay enqueues retained messages into the subscription's queue after its binding
has been added, so a live message for a matching topic can reach the queue first.
The subscriber can then receive a retained message after a newer live message
for the same topic. This applies to every backend and to exact topic filters
too. Replay used to be sent to the client directly, right after SUBACK.

Replayed messages have priority 5, so queues that support priorities deliver
them before queued messages without an explicit priority.

When `mqtt.durable_queue_type = quorum`, replayed messages may overtake
live messages, because of the priority. A live message that arrives while
retained messages are being read from the store is delivered immediately.

When using classic queues (the default), `mqtt.classic_queue_priorities = true`
needs to be set for a similar effect. It declares new classic subscription
queues with `x-max-priority` 1. It is not on by default, because of the higher cost
of declaring and deleting classic queues with priorities.

The QoS 0 queue type of clean sessions delivers to the connection
directly, so priorities are ignored.

### Wildcard Replay

A backend that exports the optional `match/4` callback replays retained messages
for wildcard filters. DETS (the default), ETS and the no-op backend do not, so
their subscriptions do not fetch retained messages for wildcard filters. Exact
filters replay with every backend.

Whether the configured backend exports `match/4` is cached in `persistent_term`
when the plugin starts and cleared when it stops, so a subscription does not
check the module. Changing the backend requires restarting the MQTT plugin.

### Replay Concurrency

SUBACK does not wait for retained replay. Pages are matched outside the
connection process, and the retainer of a virtual host runs at most 64
page reads at a time, queueing the rest. Requesting another replay for the
same filter cancels any replay still in progress.

The first page waits for the results of earlier retained writes from the
same connection. It does not wait for writes from other connections.

MQTT `5.0` subscriptions with Retain Handling `1` do not replay retained
messages when the topic filter already exists in the session, even if QoS or
other subscription options change.

### Store Backends

`mqtt.retained_message_store` names a module implementing the
`rabbit_mqtt_retained_msg_store` behaviour. `new/2`, `recover/2`, `store_batch/2`,
`lookup/2`, `info/1`, `purge/1`, `metrics_reader/1` and `terminate/1` are
required. The other callbacks are optional because a store that keeps its data
in node-local files has nothing to do in them. Without them, the plugin falls
back as follows:

| Callbacks | Without them |
| --- | --- |
| `handle_event/2` | Any message to the retainer other than its own stops it |
| `match/4` | Wildcard filters do not replay retained messages; an exact filter is looked up with `lookup/2` |
| `read_handle/1` | The store state is used as the read handle |
| `expires_internally/0` | The retainer expires messages with timers on each node |
| `stored_size/2` | Quota checks read the stored message with `lookup/2` |
| `delete_vhost/1` | Deleting a vhost removes only its files in the node data directories |
| `store_metrics/0` | No node-wide store metrics are exported |
| `status/0` | Diagnostics show only the module |

A `store_batch/2` that returns `pending` completes the write later, either by
sending `{mqtt_retained_store, Completions}` to the retainer or from
`handle_event/2`. A backend continuation must
be safe to discard at any time. The replay reader holds it between pages, and
the retainer monitors the caller only while a page request is outstanding. ETS, DETS and the no-op
store implement only the required callbacks.

### Adapting a synchronous write backend

Implement and export `store_batch/2`. The retainer passes a list even for a
single write. A synchronous backend can perform each operation separately and
return one result per reference. For example, a backend whose `put/3` and
`remove/2` helpers return `ok` or a definitive `{error, Reason}` can use:

```erlang
store_batch(Writes, State) ->
    Results = [{Ref, write(Topic, Msg, State)}
               || #{ref := Ref, topic := Topic, message := Msg} <- Writes],
    {State, Results}.

write(Topic, undefined, State) -> remove(Topic, State);
write(Topic, Msg, State) -> put(Topic, Msg, State).
```

Deleting an absent topic succeeds. For a durable store, a write with
`confirm => true` must reach its durability guarantee before returning `ok`.
Propagate storage errors to the retainer so it can send the correct PUBACK.

If a timed-out command can still apply, return `{uncertain, Reason}` for its
reference. Complete that reference once the outcome is known or the backend has
fenced the old command. Recovery must also prevent an old command from replacing
a newer write after a retainer restart. A backend that still supports older
RabbitMQ releases can keep exporting its original `insert/3` and `delete/2`.

The shared `retained_store_contract.hrl` has a `write_timeout` group for
backends with uncertain writes. Set `retained_store_delay_write` to a function
taking the test configuration and a publish function. It holds the underlying
write command, runs the publish through its timeout, then returns a function
that tries the held command after the test has confirmed a replacement.

### Store Status and Purging

`rabbitmq-diagnostics mqtt_retained_store_status` shows the configured store
module and any diagnostics the backend provides through `status/0`.

`rabbitmqctl mqtt_retained_store_purge [-p <vhost>]` removes all retained messages
for the selected virtual host (default `/`), including expired messages and topics
starting with `$`. It clears the whole store with a replicated backend,
and only the target node's store with ETS and DETS. It does not publish empty
messages or remove messages already fetched for replay or queued for subscribers.
The purge waits for writes already admitted by the target node's retainer,
including those with an uncertain outcome. Later writes on that node wait for
the purge to finish. Other nodes can continue writing to a replicated store.

### Retained-store metrics

The [`rabbitmq_mqtt_prometheus` plugin](../rabbitmq_mqtt_prometheus/README.md)
exposes retained-store metrics to Prometheus.

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md).

### Running Tests

From the root of the `rabbitmq-server` repository, run

    gmake -C deps/rabbitmq_mqtt tests

Common Test starts RabbitMQ nodes with the plugin enabled for integration tests.

## Copyright and License

(c) 2007-2026 Broadcom. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.

Released under the [Mozilla Public License](https://www.rabbitmq.com/mpl.html),
the same as RabbitMQ.
