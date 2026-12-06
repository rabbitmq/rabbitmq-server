#!/usr/bin/env python

import pika

conn = pika.BlockingConnection(pika.ConnectionParameters(host='localhost'))
ch   = conn.channel()
ch.confirm_delivery()

ch.exchange_declare(exchange="hrx", exchange_type="x-headers-regex", durable=True)

ch.queue_declare(queue="acme", durable=True)
ch.queue_purge(queue="acme")

# x-tenant starts with "x-", so it is only matched with all-with-x or any-with-x
ch.queue_bind(exchange="hrx", queue="acme",
              arguments={"x-match": "all-with-x", "x-tenant": r"^acme-\d+$"})

for tenant in ["acme-1", "acme-42", "acme-x", "other-1"]:
    ch.basic_publish(exchange="hrx", routing_key="", body="",
                     properties=pika.BasicProperties(headers={"x-tenant": tenant}))
print("Done publishing.")

count = ch.queue_declare(queue="acme", durable=True, passive=True).method.message_count
print("acme: {} messages".format(count))

conn.close()
