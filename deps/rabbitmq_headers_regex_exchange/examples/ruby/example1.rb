#!/usr/bin/env ruby

require 'bunny'

conn = Bunny.new
conn.start

ch = conn.create_channel
ch.confirm_select

x = ch.exchange("hrx", type: "x-headers-regex", durable: true)

teams     = ch.queue("teams", durable: true)
ops_or_eu = ch.queue("ops-or-eu", durable: true)
[teams, ops_or_eu].each(&:purge)

teams.bind(x, arguments: {"x-match" => "all", "team" => '^[Tt]eam\d$'})
ops_or_eu.bind(x, arguments: {"x-match" => "any", "team" => "^ops$", "region" => "^eu-"})

[
  {"team" => "Team3"},
  {"team" => "team7", "region" => "eu-west-1"},
  {"team" => "Team12"},
  {"team" => "ops", "region" => "us-east-1"},
  {"region" => "us-east-1"}
].each do |headers|
  x.publish("", headers: headers)
end

ch.wait_for_confirms
puts "Done publishing!"

[teams, ops_or_eu].each { |q| puts "#{q.name}: #{q.message_count} messages" }

conn.close
