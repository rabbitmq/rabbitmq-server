#!/usr/bin/env ruby

require 'bunny'

conn = Bunny.new
conn.start

ch = conn.create_channel
ch.confirm_select

x = ch.exchange("hrx", type: "x-headers-regex", durable: true)

acme = ch.queue("acme", durable: true)
acme.purge

# x-tenant starts with "x-", so it is only matched with all-with-x or any-with-x
acme.bind(x, arguments: {"x-match" => "all-with-x", "x-tenant" => '^acme-\d+$'})

["acme-1", "acme-42", "acme-x", "other-1"].each do |tenant|
  x.publish("", headers: {"x-tenant" => tenant})
end

ch.wait_for_confirms
puts "Done publishing!"

puts "acme: #{acme.message_count} messages"

conn.close
