# RabbitMQ MQTT Prometheus

This plugin exposes the retained message store metrics of `rabbitmq_mqtt` to Prometheus.
It also exposes the metrics of the configured retained message store backend, if the
backend provides any.

## Installation

This plugin ships with RabbitMQ. Like all other plugins, it must be enabled
before it can be used:

```bash
[sudo] rabbitmq-plugins enable rabbitmq_mqtt_prometheus
```

## Retained-store metrics

When both this plugin and `rabbitmq_prometheus` are enabled, the collector exposes
retained-store metrics on `/metrics` and `/metrics/per-object`. The same families
are available on `/metrics/detailed?family=mqtt_retained`. All three support the
`vhost` filter. All shared metrics have a `vhost` label, and the scrape target identifies
the node. The default endpoint deliberately keeps vhost labels so quota saturation
can be monitored per vhost; this adds about 34 series per initialized vhost. No metric uses a topic,
filter, connection or client identifier as a label.

The following suffixes use the `rabbitmq_mqtt_retained_` prefix:

| Suffix | Type | Labels besides `vhost` |
| --- | --- | --- |
| `replays_total` | Counter | `outcome`: `completed`, `limited`, `cancelled`, `error` |
| `replay_duration_seconds` | Histogram | None |
| `replay_messages_total` | Counter | None |
| `writes_total` | Counter | `outcome`: `ok`, `quota_exceeded`, `overloaded`, `timeout`, `error`, `superseded` |
| `writes_pending` | Gauge | `state`: `waiting`, `submitted`, `uncertain` |
| `store_messages` | Gauge | None |
| `store_messages_limit` | Gauge | None |
| `store_bytes` | Gauge | None |
| `store_bytes_limit` | Gauge | None |
| `available` | Gauge | `component`: `store` |

Storage limit gauges report the limits held by the retainer, which change on
retainer restart. Unlimited limits are `-1`; zero remains zero. The histogram has finite bucket
boundaries of `0.001`, `0.01`, `0.1`, `0.5`, `1`, `2.5`, `5`, `10` and `30`
seconds, followed by the infinite bucket. It also exports `_count` and `_sum`.

A replay is counted once per finished subscription filter, including exact
lookups and empty results. Skipped replays, including Retain Handling suppression
and `replay_limit = 0`, do not count. `limited` means traversal stopped at the
message limit without establishing exhaustion. `cancelled` covers unsubscribe,
replacement and connection closure.

A write is `superseded` when a later unconfirmed write to the same topic replaces it
before it is submitted to the store.

Replay duration covers completed and capped replays from subscription through
server-side enqueueing. It includes flow-control delays but excludes
cancellation cleanup. It does not measure client
receipt or PUBACK latency. `replay_messages_total` counts messages handed to
subscription delivery, including repeated replay to different subscribers, but
excludes expired messages skipped before enqueueing. Delivery can subsequently
fail or expire.

Write counters record the first outcome reported by the retainer, for both
QoS levels and empty-payload deletion. Internal expiry and administrative purge
are excluded. A timeout followed by eventual backend success is counted only as
a timeout. `uncertain` continues to count that write until its outcome is
resolved. An admitted write is `waiting` until submission. It stays `submitted` while
the backend processes or retries it. These are store operations, not MQTT PUBACK
counts. Abrupt process death can prevent a final outcome from being recorded.

Store usage is read during each scrape, without a sampling cache. ETS reads
table information; DETS calls its table process. A replicated backend should
read locally maintained usage rather than query a replica or scan messages. The
required `metrics_reader/1` callback returns an `{M, F, A}` tuple containing
stable store identifiers. The collector calls this reader outside the retainer.

Usage reports locally applied entries, excluding pending reservations. Entries
can include messages not yet removed by expiry. ETS reports table memory and
DETS reports file size, matching their quota accounting. Byte values of different
backends are not equivalent measurements of physical storage. Do not sum replica
usage to obtain a cluster total. Quotas remain best-effort limits and can reject
writes before reported usage reaches the configured limit because pending writes
reserve capacity.

`available` reports local component availability, not cluster write quorum. A
failed usage read omits the usage series and reports store unavailability rather
than returning an old value or zero. Gauges owned by a dead process are omitted.
New owners start at zero. Counters and histograms survive retainer restarts,
reset when the retainer supervisor or plugin restarts, and are removed on
virtual host deletion.

### Backend metrics

A retained message store can export node-local metrics of its own through the
optional `store_metrics/0` callback. The collector calls the callback of the
configured backend on each scrape and exposes the result with the same
`rabbitmq_mqtt_retained_` prefix. These metrics have no `vhost` label.

The ETS, DETS and no-op backends do not export any.

## License

See [LICENSE](./LICENSE).
