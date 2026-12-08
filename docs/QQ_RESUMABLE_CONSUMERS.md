# Plan: resumable quorum queue consumers

## Problem

A quorum queue removes a consumer as soon as its channel or session process goes down for any
reason other than `noconnection`. The consumer's unsettled messages are returned. A client that
reconnects a moment later starts from scratch:

 * A message that the client processed but could not settle before the connection went away is
   delivered again, possibly to another consumer
 * A message that the client is still processing when the connection fails is delivered to it a
   second time, as a new delivery
 * Deferral claims that the consumer held go back to the shared deferred map

A `noconnection` down already gets different treatment. The consumer is marked `suspected_down`,
keeps its checked out messages, and a `consumer_disconnected_timeout` timer returns them if the
node does not come back. `nodeup` marks the consumer `up` again. This works only because the same
process comes back. A process that has exited does not come back, so a resumed consumer needs a
way to attach a new process to the existing consumer.

## Proposal

An AMQP 1.0 client asks for a resumable link on attach. When the session process goes down, or
the node it runs on is disconnected, the queue keeps the consumer and its checked out messages for
the resume timeout. A later attach with the same container id and link name resumes the consumer.
The attach carries the client's `unsettled` map, and a single checkout command applies the client's
outcomes, keeps the deliveries the client still holds, and returns the rest to the queue. The
session then resumes the deliveries the client holds, with AMQP 1.0 link recovery. If the timeout
fires first, the queue removes the consumer as it would have on the original down.

Keeping the messages for the whole timeout means a detached consumer holds them back from the other
consumers for that long. This is intended: the messages may already have been processed, and only
the consumer that received them can settle them.

Queues with single active consumer enabled are out of scope:

 * A detached active consumer would stop all consumption from the queue for the whole timeout, even
   when a waiting consumer is ready. Moving to the next consumer straight away is the reason to use
   single active consumer
 * Ordering does not need it. When the active consumer goes down, its messages are returned ahead of
   the ready messages and go to the next active consumer
 * It would need the most invasive machine changes: `active_consumer/1`, the quiescing path of
   `activate_next_consumer/2`, the single active consumer fold in `evaluate_consumer_timeout`, and
   rules for waiting consumers

On such a queue, a message that the client processed but could not settle still goes to the next
active consumer, as it does today. An application that needs resuming with a single consumer uses a
queue without single active consumer and attaches one consumer.

The resume timeout is always lower than the consumer timeout. This means that a message delivered
just before the detach cannot reach its consumer timeout before the resume window ends. It does not
hold for a message that was delivered earlier, see section 2.

### 1. Opting in

A link is resumable only if all of these hold:

 * The source has `durable = unsettled-state` and a `timeout` greater than `0`. The defaults are
   `none` and `0`, so a client has to ask for both. A timeout alone is not enough: clients that pick
   a new link name on every attach could never resume, and would only delay their messages on every
   disconnect
 * The link is not pre-settled: `snd-settle-mode` is not `settled`. Such a link has no unsettled
   deliveries to recover
 * The source is a queue address. Dynamic sources and JMS topic subscriptions are excluded. JMS
   subscription links already use detach with `closed = false` to keep the subscription
   (`rabbit_amqp_session.erl:1487`)
 * The queue is a quorum queue whose effective machine version is `10`, single active consumer is not
   enabled, it allows resumable consumers, and it is below its limit of resumable consumers, see
   section 5. `x-single-active-consumer` is a queue argument, and policies cannot change it, so the
   consumer strategy cannot change while a consumer is detached

A granted link has the offered capability `rabbitmq:resumable-link` in the attach reply, next to the
ones `link_capabilities/1` already offers. A client treats a link as resumable only if that
capability is there. The terminus fields alone are not proof: today `ensure_source/6` echoes the
client's `durable`, `expiry-policy` and `timeout` unchanged (`rabbit_amqp_session.erl:4752`), so a
`4.x` broker appears to grant a timeout that it does not honour.

Otherwise the attach reply leaves the capability out and says so with `durable = none`,
`expiry-policy = link-detach` and `timeout = 0`. Correcting the echo is a fix in its own right and
can ship first.

The broker decides on every attach. A link granted at first can be downgraded at a later attach, for
example because a policy was removed, the queue reached its limit, or its leader runs machine version
`9`. A client that asks for a resumable link can send an `unsettled` map on such an attach, so the
broker accepts the map and ignores it, see section 3.

The queue gets a `consumer_resume_timeout_max` value in `#cfg{}`, from a queue argument and a
policy, `x-consumer-resume-timeout-max` and `consumer-resume-timeout-max`, with a node-wide default.
A missing value or `0` means the queue does not allow resumable consumers. The machine caps the
requested timeout at that value and keeps it below the consumer's own timeout from
`get_consumer_timeout/2`. `never` as the expiry policy gets the capped timeout too.

### 2. Machine

The work needs quorum queue machine version `10`. That version is new and unreleased, so its records
can still change without another version or a conversion step. `convert_v9_to_v10/2` sets the new
fields to their defaults.

**State.**

 * `consumer_meta()` gets `resume => #{id := binary(), timeout := milliseconds()}`. The machine
   reads the resume settings from the metadata and does not copy them into `#consumer_cfg{}`
 * `consumer_status()` gets `{detached, ExpiresAt, Status}`, where `Status` is the status the
   consumer had, including a `{timeout, _}` wrapper. A resumable consumer is never
   `suspected_down`, see below
 * `#consumer{}` gets `resume_pending = [] :: [msg_id()]`, the deliveries to resume, in id order
 * The state gets `resume_ids = #{{rabbit_types:username(), binary()} => consumer_key()}`, so that a
   checkout finds the consumer without scanning `consumers`. The key includes the user name, see
   section 5

**Down.** In `handle_down/3` a resumable consumer goes to `{detached, ExpiresAt, Status}` instead of
`cancel_consumer/5`. It keeps `checked_out`, `next_msg_id` and `deferred_claims`. Its credit drops to
`0`, so it gets no new messages. The machine emits
`{timer, {consumer_resume_timeout, CKey}, ExpiresAt, {abs, true}}`, with `ExpiresAt` taken from
`system_time` in the command metadata. A down for a consumer that is already detached does nothing.
A down like that comes from the monitor on a dead pid, for example after `purge_nodes` or a
re-monitor.

`orphan_settling/4` does not run, because the consumer is not removed. Messages with a pending
transactional settlement stay with the transaction, see "Transactions" below.

**`noconnection`.** This is the main broker failure case: the node that hosts the session crashes or
is partitioned. A resumable consumer handles `{down, Pid, noconnection}` like any other down: it goes
to `detached` with the resume timer. It does not go to `suspected_down`, and
`consumer_disconnected_timeout` does not apply to it. That timer defaults to 60 seconds and returns
everything whatever the resume timeout is. The consumer therefore has one state and one timer for
every way its session can go away, and the expiry time is stored, so the timer works even if the node
never comes back and no down arrives. Enqueuers and transaction owners on the same pid keep the
current `noconnection` handling.

If the node crashed, the client reconnects to another node and resumes as after any other down. If
the node was partitioned, the session may still be running, and its client may not have noticed
anything: its connection is fine, only the queue leader was out of reach. `nodeup` for a detached
consumer whose pid is on that node does not make it `up` again. The machine sends
`{consumer_detached, CTag}` to the pid instead. `rabbit_fifo_client` and
`rabbit_quorum_queue:handle_event/3` turn it into a queue type action, and the session detaches the
link with `closed = false` and the error `amqp:link:detach-forced`. The client then resumes the link,
on the same session or on a new one, with the same resume flow as after a down. If the resume window
expired during the partition, the consumer is gone. The message then makes the session detach the
link with `closed = true` instead, and the client attaches a new consumer.

The old session can still send commands from the same pid after `nodeup`, for example settlements
that `rabbit_fifo_client` resends once the leader is reachable again. Settlements are for deliveries
the old session did receive, so the machine applies them while the consumer is detached. It ignores
`#credit{}` for a detached consumer, so the consumer gets no new messages until it is resumed.

The machine only makes a consumer resumable when `#cfg.consumer_strategy` is `competing`, and
ignores the `resume` metadata otherwise. The single active consumer code paths therefore never see a
`detached` status.

**Resume.** The session sends one `#checkout{}` with the `resume` metadata and a `recover` entry that
the machine does not store:

```erlang
recover => #{incarnation := consumer_key(),
             outcomes := [{msg_id(), accepted | rejected | released | modified()}],
             held := [msg_id()]}
```

The session decodes the client's delivery tags into `incarnation` and message ids, see section 3.
`outcomes` has the tags with a terminal outcome, and `held` has the tags that the client holds with
no outcome. A client that reattaches with a null `unsettled` map sends neither list.

`apply_/3` for `#checkout{}` looks up `resume_ids` before `consumer_key_from_id/2`. If it finds a
consumer, it does all of this in the one command:

1. Takes the consumer over if it is still `up` with another pid, see "Takeover"
2. Replaces `pid` and `tag` in `#consumer_cfg{}`, monitors the new process, and cancels the timer
3. Sets the status to the base status, without the `detached` or `timeout` wrappers, and clears
   `timed_out_msg_ids`. Without this, a consumer whose messages timed out while it was detached
   stays `{timeout, up}`, which `maybe_queue_consumer/3` (`:4231`) never serves. The new session
   never saw the `released` event that would let it settle those ids
4. Sets the consumer's own `delivery_count` and `credit` to their initial values for the credit
   mode. `merge_consumer/5` keeps them, but the new link starts from scratch
5. If `incarnation` matches the consumer key, applies `outcomes` with the same code as `#settle{}`,
   `#discard{}`, `#return{}` and `#modify{}`. `complete/5` already ignores an id that is no longer
   checked out. If the incarnation does not match, the client's tags belong to an earlier consumer
   with the same resume id, and the machine ignores both lists
6. Leaves the messages with a pending transactional settlement where they are
7. Moves every other checked out message in `held` to `resume_pending`. Each one gets its
   `acquired_count` header incremented but not its `delivery_count`. It is the same delivery attempt,
   and the client may still be processing it. If the acquired limit is now exceeded, the message is
   dead-lettered with the reason `delivery_limit`. Each message's consumer timeout starts again
8. Returns every remaining checked out message to the queue as a failed delivery, with the code that
   `return_all/6` uses for a down. The client has no record of these, so the existing return path
   applies the delivery limit, dead-lettering and delayed retry, which `#checkout{}` would otherwise
   skip (`should_delay/5`, `:3290`). They can go to any consumer

The reply adds `resumed => true`, `resumable => true`, the effective timeout, `applied` (the ids from
`outcomes` that were checked out), `resume_pending`, `dropped` (the ids dead-lettered in step 7) and
`last_msg_id`. The client sets its `last_msg_id` from the reply instead of `undefined`. Without that,
a gap in the ids makes `rabbit_fifo_client` call `get_missing_deliveries/4`. That aux command returns
every checked out id in the gap (`:1966`), including the ones with a pending transactional
settlement, which would then be delivered without credit.

The command is a synchronous `process_command`, so it does not depend on the order of the
session's other commands. `rabbit_fifo_client` can stash settlements in `unsent_commands` when it is
slow (`rabbit_fifo_client.erl:507`), and resends commands at `low` priority, so a separate command
after the settlements could overtake them.

**Applying the same resume twice.** `try_process_command` can apply the checkout again after a
leader change. If the consumer is already `up` with the same pid, the command only builds the reply
from the current state. `resume_pending` is unchanged, because no credit has arrived yet. `applied`
and `dropped` are empty the second time. Those tags are then missing from the broker's `unsettled`
map, which section `2.6.13` treats as settled by the client. That is correct, because the queue has
already settled them.

**Delivering resumed messages.** Messages in `resume_pending` go out ahead of the ready messages, in
id order, and use the consumer's credit like any other delivery. The spec does not say whether a
resumed transfer uses link credit, and a receiver that enforces credit can detach with an error on a
transfer it did not grant credit for. Counting every transfer is the safe choice.

**Expiry.** `{timeout, {consumer_resume_timeout, CKey}}` checks the stored expiry time and then acts
like the down that started the detach. It calls `cancel_consumer/5` with `down`, which returns the
messages as failed deliveries and releases the claims. It also removes the entry from
`resume_ids`.

**Leader change.** Ra timers are not part of the machine state. `state_enter(leader, _)` re-issues
the timer for every detached consumer with its stored expiry time, so a leader change
does not extend the window. It does not monitor the pid of a detached consumer. Today it monitors
every consumer pid (`:1762`), so this needs a filter.

**Consumer timeout while detached.** The consumer timeout keeps running. A message delivered long
before the detach can reach it, and the queue then returns it as it does today. The client's tag
for it is then missing from the broker's `unsettled` map, so the client treats it as settled, and the
message is delivered again as a new delivery.

**Takeover.** A checkout with the resume id of a consumer that is still `up` with another pid takes
the consumer over. This is the normal case after a network failure: the
client reconnects before the broker has noticed that the old connection is gone, which can take up
to the heartbeat timeout. AMQP 1.0 requires this. Section `2.6.1` says that a link can only be active
in one connection at a time, and that when a link that is not suspended is attached again, "the
second attach succeeds and the first attach MUST then be closed with a link error of stolen".

The machine sends `{consumer_taken_over, CTag}` to the old pid. `rabbit_fifo_client` and
`rabbit_quorum_queue:handle_event/3` turn it into a new queue type action, and the old session
detaches its link with `amqp:link:stolen`.

The old session can still send credit and settlement commands before it sees the message. Every
pipelined command carries the sender in `reply_mode := {notify, _, Pid}`, as enqueues and `#tx{}`
already use (`rabbit_fifo.erl:321`, `:896`). The machine ignores `#credit{}`, `#settle{}`,
`#return{}`, `#discard{}` and `#modify{}` from a pid that is not the consumer's current pid. The
consumer keeps its key, so `consumers`, `service_queue`, `#txns.settling` and `claimed_consumers`
need no change. The old session's cancel on detach is already harmless: it uses `{Tag, self()}`
(`rabbit_fifo_client.erl:764`), and gets `consumer_not_found`.

**Transactions.** A message with a pending transactional settlement stays with its transaction. The
broker leaves its tag out of the `unsettled` map, so the client treats it as settled. If the
transaction commits, the message is settled. If it aborts after the resume, the message would stay
checked out, because step 7 did not take it. An abort for an owner that is `down` therefore returns
the messages as failed deliveries, as the prepared abort path does (`:955`). The session treats a
`transactional-state` entry in the client's map as a tag without a terminal outcome. That
transaction belonged to the old session.

### 3. AMQP 1.0 session

AMQP 1.0 already has the fields for this:

 * On the source terminus, `expiry-policy` says what starts the expiry timer, and `timeout` is the
   number of seconds the terminus is kept after that. Section `3.5.6` says that a re-attach before
   expiry stops the countdown, and that a later countdown starts again from the configured timeout
 * `durable = unsettled-state` means that "the unsettled state for durable messages is retained
   durably" (section `3.5.5`). The quorum queue keeps the checked out messages in its Raft log, so
   they survive a broker restart too
 * On the attach, `unsettled` maps delivery tags to delivery states, and `incomplete-unsettled` says
   whether the map is complete. A resuming attach has a non-null `unsettled` map, and "when
   reattaching (as opposed to resuming), the unsettled map MUST be null" (section `2.7.3`)
 * On the transfer, `resume = true` marks a delivery that is being resumed

Today `validate_attach/1` rejects a non-empty `unsettled` map and `incomplete-unsettled = true` with
not-implemented (`rabbit_amqp_session.erl:5368`), and the session never sets `resume`. The change:

 * `incomplete-unsettled = true` stays rejected on every link
 * A non-empty map stays rejected on incoming links, and on outgoing links whose source does not ask
   for a resumable link
 * On an outgoing link whose source asks for one, with `durable = unsettled-state` and a timeout, the
   map is accepted. If the link is granted, the session uses it as below. If not, the session ignores
   it and replies with a null map. Every tag of the client then falls in the "only the client has it"
   group, so the client treats them as settled. The broker returned those messages when the old
   consumer went away, and they arrive again as new deliveries. Without this, a client whose link is
   downgraded at a recovery could not attach at all

**Terminus.**

 * The resume id is the client's container id and the link name. Section `2.6.1` says that link names
   "MUST uniquely identify the link amongst all links of the same direction between the two
   participating containers", and the broker's container id is the cluster name
 * `link-detach` starts the timer at a detach with `closed = false` and when the session process goes
   down. `session-end` starts it when the session process goes down. `connection-close` is treated as
   `session-end`. A client can end a session and keep the connection, so the timer can then start
   early. To be exact, the queue would have to monitor the connection process too
 * A detach with `closed = false` sends a new `#checkout{spec = detach}`. Today the session cancels
   with `remove` for every detach (`:1510`). The session also removes the consumer from the
   `rabbit_fifo_client` state, because a later attach in the same session can reuse the handle and
   so the consumer tag. `checkout/4` would otherwise keep the old `#consumer{}` entry (`:654`)
 * A detach with `closed = true` removes the consumer as it does today, whatever the policy

**Delivery tags.** For quorum queues the delivery tag is the bare message id (`delivery_tag/2`,
`:2701`), and message ids restart at `0` for every new consumer. A resumed consumer's ids are
unchanged, but a client can come back with tags from an earlier consumer under the same resume id,
whose resume window expired. Its outcomes would then settle another consumer's messages that nobody
processed. On a resumable link, the tag is therefore the consumer key, which is the Raft index of the
checkout that created the consumer, followed by the message id: `<<Key:64, MsgId:64>>`. That is 16
octets, within the 32 that section `2.8.7` allows. The session sends the key as `incarnation`, and a
tag it cannot decode counts as one the queue does not have.

**Resolving deliveries.** Section `2.6.13` sorts each tag into one of three groups, and section
`3.4.6` works through examples. The resume checkout applies the client's outcomes before the attach
reply is built, so by the time the broker sends its `unsettled` map it has settled those deliveries.
The map therefore has only the tags of `resume_pending`, each with a `null` state. That puts every
tag in one of these groups:

 * **Only the client has it.** The tag is from another incarnation, was settled before the
   disconnect or by the resume checkout, was returned by the consumer timeout, has a pending
   transactional settlement, was dead-lettered in step 7, or was returned in step 8 because the
   client did not hold it. These deliveries "MUST be ignored by the sender, and MUST be considered
   settled by the receiver". The broker therefore sends no transfers for the outcomes it applied
 * **Only the queue has it.** This cannot happen. Step 8 returns every message the client does not
   hold, so the session never has to send a new delivery under an old tag. Section `2.6.13` allows
   this: deliveries that only the sender considers unsettled "MAY be resumed at the discretion of the
   sending application"
 * **Both have it.** These "MUST be resumed by the sender". They are the `resume_pending` entries:
   the queue sends the whole message again with `resume = true` and its original delivery tag.
   Section `3.4.6` requires the whole message when the receiver retains no data, and when it retains
   some, the sender has to resume "from some point before or at the next position which the receiver
   is expecting". The start of the message qualifies

A client loses one piece of information this way: it cannot tell a message that the queue
dead-lettered in step 7 from one that the queue had already settled. Both are settled as far as the
client is concerned.

A client that keeps no state reattaches with a null `unsettled` map. Step 8 then returns every
checked out message, and the broker's map is empty.

**Incomplete maps.** A first version leaves them out:

 * An attach with `incomplete-unsettled = true` stays rejected
 * If the broker's map does not fit in the client's maximum frame size, the session returns the
   messages that do not fit with `#return{}` and leaves them out of the map. Section `2.7.3` forbids
   new deliveries after an incomplete map until the link is attached again, so sending one would
   block the link

**Credit.** `rabbit_amqp_session` keeps `client_flow_ctl` and `queue_flow_ctl` separate. A resumed
link starts with a new client side delivery count, and the queue side resets, as a checkout already
does for a new consumer. Section `2.6.7` says that "whenever the sender increases delivery-count, it
MUST decrease link-credit by the same amount", and that the delivery count "is incremented whenever
a message is sent". It does not say whether a resumed transfer counts as a message being sent.
The Qpid Proton-J2 engine, which the RabbitMQ Java client bundles, decrements the link credit and
increments the delivery count for every completed incoming transfer, including resumed transfers
and transfers without a payload (`ProtonReceiver.handleRemoteTransfer`). The broker sends a resumed
delivery through the queue's normal credit path, so it counts against the client's credit like any
other transfer. Other implementations, such as Qpid Proton-C, still need checking before the work
is merged.

**Plumbing.** `rabbit_quorum_queue:consume/3` uses only a few keys from the checkout reply
(`rabbit_quorum_queue.erl:1880`), and `rabbit_queue_type:consume/3` returns only the queue states.
The resume fields need a way to reach the session, such as an extra return value or a queue type
action.

**Clients.** The Erlang `amqp10_client` lets a caller set `expiry_policy` on the source, but it does
not send or read `unsettled` and does not expose `resume`. It needs both for the tests in this
repository. `deps/rabbitmq_amqp_client` and the RabbitMQ AMQP 1.0 client libraries in other
languages need options for the timeout and the durability, and a way to keep unsettled delivery
states across connections. Section 7 describes this for the Java client.

### 4. Other protocols

Only AMQP 1.0 is in scope. AMQP 0-9-1, MQTT, STOMP and their WebSocket variants are out of scope:
none of them has an equivalent of the `unsettled` map, the `resume` flag or `amqp:link:stolen`, so
the client cannot settle a delivery from a previous connection, and a takeover cannot be signalled.

Only `rabbit_amqp_session` sets the `resume` metadata on a checkout. Consumers from the other
protocols never become resumable, and they keep working as today on a queue that also has resumable
AMQP 1.0 consumers.

### 5. Security and limits

The resume id comes from the client, so it cannot be trusted. Two rules keep one client from taking
another client's consumer:

 * The `resume_ids` key includes the user name, which the machine already stores in the consumer
   metadata (`rabbit_quorum_queue.erl:1873`). A checkout by another user with the same id creates a
   new consumer
 * The attach checks read access on the queue as it does today

Each detached consumer holds its checked out messages for up to the maximum timeout. The limit is
on resumable consumers per queue, not on detached ones: a connection with many resumable links
detaches them all at once, after the checkouts that could have enforced a limit. A checkout over the
limit gets a non-resumable consumer, and the attach reply says so.

Two clients with the same container id and link name take the link from each other on every
reconnect. The node logs a takeover at `info` level, so that this shows up in the logs.

### 6. Observability

 * The consumer list shows a detached consumer with `active = false` and `activity_status = detached`.
   The machine reports this through `update_consumer_handler` (`rabbit_quorum_queue.erl:770`), as it
   does today for a `suspected_down` consumer. That call is made for a dead channel pid, and whether
   it leaves a metrics row behind still has to be checked
 * The queue overview adds `num_detached_consumers` and the number of messages they hold. A detached
   consumer does not count in `consumers`, so that monitoring based on the consumer count still shows
   that nobody is consuming
 * The node logs a detach, a resume and an expiry at `debug` level, and a takeover at `info` level

### 7. Client library: the RabbitMQ AMQP 1.0 Java client

This section uses `rabbitmq/rabbitmq-amqp-java-client` as the example. The other RabbitMQ AMQP 1.0
clients need the same parts. The Java client bundles a copy of Qpid Proton-J2 under `src/main/qpid`,
so both layers can change in the same repository. Paths below are relative to its `src/main`.

**What exists.** `AmqpConsumer` already recovers a consumer after a connection failure.
`recoverAfterConnectionFailure()` opens a new receiver on the new session, and `activate()` marks the
previous `Link` as no longer current. A `Consumer.Context` from the previous link cannot be settled
any more: `DeliveryContext.settle()` tries to write the disposition on the old link, where it fails
or is lost, and `BatchDeliveryContext.add()` skips such contexts, because "the broker will redeliver
it". The application gets the message again, as a new delivery, possibly while it is still
processing the first one.

What stands in the way of resuming:

 * **Link names.** `ClientReceiverBuilder` names a receiver `receiver-<session id>:<counter>` unless
   `LinkOptions.linkName(String)` is set (`ClientReceiverBuilder.java:129`). The session id changes
   with every connection, so a recovered receiver never has the same name
 * **Container id.** `AmqpEnvironment` creates its `ClientOptions` without an id
   (`AmqpEnvironment.java:84`), so `ClientInstance.containerId()` returns `null`, and
   `ClientConnection` uses its own connection id instead (`ClientConnection.java:904`). That id is new
   for every connection, including the one a recovery opens, so the container id changes at every
   recovery
 * **Terminus.** `createNativeReceiver` sets no durability or timeout on the source for queue
   addresses
 * **Engine.** Proton-J2 sends no `unsettled` map on attach, does not expose the map in the broker's
   attach reply, and ignores `resume` on incoming transfers. A resumed transfer without a payload would
   reach the message handler as an empty message
 * **Unsettled count.** `unsettledMessageCount()` and `replenish` use a counter in the `Link`, and a
   new `Link` starts at `0` (`AmqpConsumer.java:554`). `DeliveryContext.link` is final, so a context
   always settles against the link it came from
 * **Link errors.** The consumer's close handler calls `ExceptionUtils.maybeCloseOnException`, which
   closes the consumer for not-found, resource-deleted and unauthorized-access errors
   (`ExceptionUtils.java:184`). For any other link error, `amqp:link:stolen` included, it does nothing,
   and the consumer stays open with a dead receiver. Only a connection failure starts a recovery
   (`AmqpConnection.java:519`). The same handler instance is passed to the receiver of every
   generation (`AmqpConsumer.java:164`, `:442`, `:527`)

**API.** Resuming is opt in on the consumer builder:

```java
Environment environment = new AmqpEnvironmentBuilder()
    .containerId("orders-service-0")
    .build();

Consumer consumer = connection.consumerBuilder()
    .queue("orders")
    .resumable("orders-consumer", Duration.ofSeconds(30))
    .messageHandler((ctx, msg) -> { /* ... */ })
    .build();
```

 * `AmqpEnvironment` always sets `ClientOptions.id(...)`: the value of a new
   `EnvironmentBuilder.containerId(String)`, or a UUID generated once per environment. Every
   connection of the environment, including the ones that recoveries open, then has the same container
   id. This is needed for resuming at all, and is harmless otherwise
 * `resumable(Duration)` generates a link name once per `Consumer` instance and keeps it across
   recoveries. This covers a connection failure within one process
 * `resumable(String name, Duration)` uses the given name. Together with `containerId(String)`, a
   restarted application can take over the consumer of the previous process straight away. With a
   generated name, the consumer of a process that crashed or was killed holds its messages for the
   whole timeout. That is the main reason for the named variant, even though a restarted process attaches with a null map (see
   "State across restarts")
 * The container id and name pair has to be unique and stable per process, for example from a
   Kubernetes StatefulSet pod name. Several replicas with the same configuration take the link from
   each other, and all but one close, see "Takeover". `build()` rejects a second consumer with the same
   name on the same queue in one environment
 * The timeout is sent in seconds. `build()` rejects a `Duration` below one second or with a
   fractional second, rather than round it
 * `build()` rejects `resumable` together with pre-settled delivery, direct reply-to (which
   `AmqpConsumer.java:143` folds into pre-settled), and any `stream()` option. The client does not know
   the queue type, so classic queues and streams rely on the broker's downgrade
 * Whether the broker granted the link is decided at every attach, from the `rabbitmq:resumable-link`
   capability in the reply (section 1). Without it, the consumer works as it does today and logs at
   `info` level that the link is not resumable. A link that is downgraded at a recovery drops all
   entries, and their contexts become no-ops

**Unsettled state.** A resumable consumer keeps a map from delivery tag to an entry. The tag bytes
are copied when the delivery arrives, because the engine releases them on settle
(`ProtonReceiver.java:243`). An entry holds:

 * The outcome, once the application has settled
 * The current binding: the `Link` and the engine delivery the entry is attached to, or none while
   the connection is down
 * Whether it is still held by the application or only kept as a settled entry, see below

`DeliveryContext` refers to its entry rather than to a `Link`. Settling and binding race: an
application thread settles while the proton executor of a new connection binds the entry to a resumed
delivery. Each connection has its own executor, so confinement to one executor cannot order them.
Settle and bind therefore take a lock on the entry, or use a compare-and-set state machine. Settle
records the outcome and then reads the binding. Bind sets the binding and then reads the outcome.
Whichever runs second writes the disposition, so the outcome reaches exactly one delivery.

Settle always records the outcome first, whether or not the link is current. `Link.current` only
changes in `activate()`, after the new attach has been sent, so between the connection failure and
`activate()` a settle would otherwise call `delivery.disposition` on a dead link and lose the outcome.

`BatchDeliveryContext` follows the same rules for each context:

 * `add()` accepts contexts from an earlier generation, and marks a context as taken by the batch
   without treating it as settled
 * `settle()` records the outcome in every entry, then groups the entries by their current link and
   computes delivery id ranges from their current deliveries. Entries without a binding get only the
   recorded outcome
 * Step 6 of the recovery below checks the entry's outcome, not `DeliveryContext.settled`

The unsettled count moves from `Link` to the consumer for resumable consumers. Binding a resumed
delivery does not change it, because the entry was already counted when the message first arrived.
Settling decrements it once, on whichever link the entry is bound to, and queues `replenish` on that
link's executor.

**Settled entries.** The client settles with `settled = true`, so the broker sends no confirmation,
and the client cannot tell whether a disposition written just before a connection failure arrived.
The consumer therefore keeps settled entries for a while. Dispositions go out in order on one
connection, so the ones the broker has not processed are the most recent ones. They are also a
subset of the messages the broker has checked out to this consumer, which `replenish` keeps at or
below `initialCredits` (`AmqpConsumer.java:635`). Keeping the last `initialCredits` settled entries
therefore covers every lost disposition, and the map holds at most about twice the credit.

"Most recent" is the order in which the dispositions are queued on the proton executor, not the order
of the application's calls, which differs when several threads settle. The consumer records that
order when it queues the disposition. The bound relies on this client's own replenish rule: a client
that grants credit differently has to size the retention to the most messages it lets the broker
check out.

Sending an outcome for a tag the broker has already settled is harmless. The broker leaves the tag
out of its map, and both ends treat it as settled. Message ids are not reused within a consumer
incarnation, so a kept outcome cannot apply to another delivery.

**Recovery.** `recoverAfterConnectionFailure()` changes as follows for a resumable consumer. Work
items queued before the failure keep running with their contexts, which is what makes them held
entries.

1. It builds the `unsettled` map from the entries, under each entry's lock: a recorded outcome
   becomes that outcome, and a held entry without one becomes `null`. It encodes the map and checks
   the size against the connection's maximum frame size, which defaults to 65536 bytes
   (`ConnectionOptions.java:53`). A `modified` outcome carries the application's annotations, so the
   size cannot be predicted from the number of entries. If the map does not fit, the consumer drops the
   oldest settled entries first, then held entries, until it fits. The broker accepts a partial map
   with `incomplete-unsettled = false`, because it returns every message the map does not list
   (section 2, step 8). The contexts of dropped held entries become no-ops
2. It opens the receiver with the same container id and link name, the source options from section 1,
   and the map. An empty map is sent as an empty map, not as null, so that the attach is a resume
3. It reads the capability and the broker's `unsettled` map from the attach reply. Without the
   capability, the link was downgraded, see "API". With it, every entry whose tag the broker does not
   list is settled as far as the broker is concerned. A settled entry is dropped. A held entry's context
   becomes a no-op, the unsettled count goes down, and the consumer logs at `debug` level, because
   the message will arrive again as a new delivery while the first handler is still running. The other
   entries do not change until the resuming transfers for them have arrived. If the connection fails
   again in between, the next recovery sends the same map, and the broker then leaves out the tags it
   has already settled
4. It grants credit as today. Credit is granted after `activate()` (`AmqpConsumer.java:549`), and the
   receiver opens with `creditWindow(0)`, so no transfer arrives before the reply has been read. A
   paused consumer grants no credit after a recovery (`:557`). Its recorded outcomes then stay unsent
   until `unpause()`, while the consumer timeout keeps running. The documentation for `pause()` has to
   say this
5. The broker sends no transfer without a payload: it applied the client's outcomes before the
   reply, and step 3 already handles their tags. A held entry that the broker leaves out of its map
   may have been dead-lettered on the acquired limit (section 2, step 7), so the consumer cannot
   tell it from a message that will arrive again
6. For a resuming transfer, the consumer binds the entry to the new delivery. If the
   entry has an outcome, the bind writes it straight away. If not, the application settles it later
   through the same context. The message handler is not called, because the application already has
   the message
7. Transfers with `resume = false` are new deliveries and go to the message handler as today
8. Once the broker's map has been worked through, the entries that existed before the recovery and
   are not bound to a resumed delivery are dropped

Step 6 does not run the message handler, so it does not trigger the existing replenish paths,
which run on work item completion and on settle (`AmqpConsumer.java:92`). It still uses link credit
(`ProtonReceiver.java:430`). It therefore calls `replenish(link)` on the proton executor. Without
it, a consumer whose credit is used up by resumed deliveries that the application settled while the
connection was down stalls.

Step 6 is the gain over today's recovery: a message that the application is still processing when
the connection fails is not delivered to it a second time, and its outcome is not lost.

**Takeover.** `amqp:link:stolen` means another connection with the same container id and link name
has resumed the consumer. The close handler of a resumable consumer handles it:

 * It checks that the closed receiver is the consumer's current receiver. A `stolen` detach for an
   earlier generation, which the consumer's own resume can cause, is ignored. The handler is built per
   generation, like the one from `createNativeHandler`, so that it knows which receiver it belongs to
 * It sets `closed` straight away, under `lifecycleLock`, rather than through the work service. A
   connection failure right after the detach then cannot start a recovery that takes the link back
 * It closes the consumer with a dedicated exception, so that the application can tell this case from
   other failures

**Forced detach.** After a partition heals, the broker detaches a resumable link with
`closed = false` and `amqp:link:detach-forced` (section 2, "`noconnection`"). The connection is
still up, so the connection recovery does not run, and today the close handler ignores the error. For
a resumable consumer, the close handler of the current generation starts a link recovery instead: the
same steps as `recoverAfterConnectionFailure()`, on the consumer's current session. A detach with
`closed = true` means that the resume window expired, and the link recovery then attaches with a null
map. Both go through `lifecycleLock` like a connection recovery, so that the two cannot run at once.

**State across restarts.** The map lives in memory, so it covers recovery within one process. A
restarted application has lost the messages it was processing, so it attaches with a null map. With
the same container id and name, it takes over the old consumer, and the broker returns all its
messages, which arrive as new deliveries. A pluggable store for the map, so that an application that
records its outcomes durably can settle them after a restart, is left for later.

**Engine changes.** They are small, because `IncomingDelivery.getTag()` already exists
(`engine/IncomingDelivery.java:156`), and the map from tags to entries can live in `AmqpConsumer`:

 * `ProtonIncomingDelivery` stores `resume` from the first transfer of a delivery and exposes it
 * `ProtonLink` gets a setter for the local attach's `unsettled` map and a getter for the remote one
   (`ProtonLink.java:74`). The codecs already handle both fields
 * `ReceiverOptions` and `ClientReceiver` pass them through, and `ClientDelivery` gets a tag accessor.
   It has only `getDeliveryId()` today (`ClientDelivery.java:144`)
 * `handleRemoteTransfer` does not change. Its credit and delivery count updates match section 3

The check for `resume` goes at the top of the native handler from `createNativeHandler`
(`AmqpConsumer.java:398`), before `metricsCollector.consume()` and the dispatch. Resumed transfers are
not counted as consumed messages, and each disposition is counted once. The receiver must not use
`createDurableSource` (`ClientReceiverBuilder.java:200`), which sets `expiry-policy = never` and the
`copy` distribution mode.

**Tests.** The Java client's test suite runs against a broker. Closing the connection from the broker
side, with `rabbitmqctl close_connection` or the HTTP API, exercises the session down path of
section 2. Stopping the node that hosts the connection exercises the `noconnection` path. The cases:

 * A message being processed when the connection closes is settled after the recovery, and the
   handler does not see it again
 * A message settled just before the connection closes stays settled
 * Resumed deliveries that use up all the credit do not stall the consumer
 * `unsettledMessageCount()` is right after a resume
 * A settle that races the recovery, using `beforeActivateHook` (`AmqpConsumer.java:129`), for single
   and batch contexts, and a batch that spans a recovery
 * A second connection failure between the attach reply and the resuming transfers
 * A map that does not fit in the frame size, including `modified` outcomes with annotations
 * A held message that is dead-lettered on the acquired limit
 * An expired resume window: the old contexts become no-ops, and the messages arrive as new deliveries
 * A broker without the capability, such as `4.x`, and a downgrade at recovery
 * A partition that heals: the forced detach starts a link recovery on the same connection, with and
   without an expired resume window
 * `amqp:link:stolen`: the dedicated exception, no recovery afterwards, and a `stolen` detach for an
   earlier generation that is ignored
 * A paused consumer across a recovery
 * Metrics: resumed transfers are not counted as consumed, and each disposition is counted once
 * A restarted process with the same container id and name takes over the consumer straight away

## Open questions

 * Which default for `consumer-resume-timeout-max`: off, or a short value such as 60 seconds?
 * Do AMQP 1.0 implementations other than Qpid Proton-J2 count resumed transfers against link
   credit? The spec does not say. Proton-J2 counts every transfer, and section 3 follows it
 * A message that makes the client crash every time is resumed on every reconnect. Only the acquired
   limit stops that, and it is unlimited by default. Is that acceptable, given that the client's own
   unsettled state shows the message?

## Testing

 * `rabbit_fifo_SUITE` covers each of these: detach on down and on `noconnection`, resume with each
   kind of outcome, a resume applied twice, an incarnation mismatch, expiry with absolute timers,
   leader change, takeover and stale commands from the old pid, `nodeup` for a detached consumer
   with and without an expired window, credit from a detached consumer's pid, `resume` metadata
   ignored on a single active consumer queue, a consumer timeout while detached, the acquired limit
   on resume, the delivery limit and delayed retry on the returned messages, and a transaction abort
   after a resume
 * `rabbit_fifo_prop_SUITE` adds detach, resume and takeover to the generated commands, and checks
   that no message is lost or delivered to two live consumers
 * `amqp_client_SUITE` or a new suite covers the attach reply for resumable and non-resumable links,
   including the `rabbitmq:resumable-link` capability, each group from section 3, a stateless
   reattach, `amqp:link:stolen`, a broker map that does not fit in the frame size, a partial client
   map, the downgrade for classic queues, streams and single active consumer queues, and a map that
   is accepted and ignored on a downgraded link. This needs the `amqp10_client` changes from
   section 3
 * Mixed-version tests check that a checkout against a version `9` machine gets a non-resumable
   consumer
