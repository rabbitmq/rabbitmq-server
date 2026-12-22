# MQTT scalability

[Native MQTT](https://www.rabbitmq.com/blog/2023/03/21/native-mqtt) is designed for millions
of connections and even more subscriptions. No change or design may regress this, including
changes to `deps/rabbitmq_web_mqtt` and to code in `deps/rabbit` that MQTT calls.

Keep these cheap: memory per connection, connection rate, mass disconnects, and reconnect
storms after a node is killed or during a rolling upgrade.

For any new feature, state what it costs per connection and subscription, and what happens
when millions of clients use it at once. If it can't scale, say so.


## Rules

 * One lightweight process per connection. Don't add processes, monitors, periodic timers
   or state that clients not using a feature pay for
 * QoS 0 delivery through `rabbit_mqtt_qos0_queue` stays stateless, with no queue process
 * Try to avoid metadata store writes per connect or disconnect
 * Don't add a single process or synchronous cluster-wide call that all clients go through
 * Don't scan or list all connections, queues or bindings per client.
