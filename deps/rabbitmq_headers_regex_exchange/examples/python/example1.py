#!/usr/bin/env python

import pika

conn = pika.BlockingConnection(pika.ConnectionParameters(host='localhost'))
ch   = conn.channel()
ch.confirm_delivery()

ch.exchange_declare(exchange="hrx", exchange_type="x-headers-regex", durable=True)

for q in ["teams", "ops-or-eu"]:
    ch.queue_declare(queue=q, durable=True)
    ch.queue_purge(queue=q)

ch.queue_bind(exchange="hrx", queue="teams",
              arguments={"x-match": "all", "team": r"^[Tt]eam\d$"})
ch.queue_bind(exchange="hrx", queue="ops-or-eu",
              arguments={"x-match": "any", "team": "^ops$", "region": "^eu-"})

messages = [
    {"team": "Team3"},
    {"team": "team7", "region": "eu-west-1"},
    {"team": "Team12"},
    {"team": "ops", "region": "us-east-1"},
    {"region": "us-east-1"},
]

for headers in messages:
    ch.basic_publish(exchange="hrx", routing_key="", body="",
                     properties=pika.BasicProperties(headers=headers))
print("Done publishing.")

for q in ["teams", "ops-or-eu"]:
    count = ch.queue_declare(queue=q, durable=True, passive=True).method.message_count
    print("{}: {} messages".format(q, count))

conn.close()
