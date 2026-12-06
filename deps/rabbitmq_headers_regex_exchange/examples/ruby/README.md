# RabbitMQ Headers Regex Exchange Examples in Ruby

This directory contains runnable Ruby examples for the [RabbitMQ Headers Regex Exchange plugin](../../README.md).

## Prerequisites

The examples assume a RabbitMQ node with the `rabbitmq_headers_regex_exchange` plugin
enabled is running on `localhost` and that default user credentials and virtual host
were not deleted.

## Dependency Installation

``` sh
bundle install
```

## Workload Details

The first example binds two queues to an `x-headers-regex` exchange named `hrx`:

 * `teams` with `x-match` set to `all` and `team` set to `^[Tt]eam\d$`
 * `ops-or-eu` with `x-match` set to `any`, `team` set to `^ops$` and `region` set to `^eu-`

It publishes five messages. `teams` gets the ones with a `team` header of `Team3` and `team7`,
and `ops-or-eu` gets the one from `eu-west-1` and the one from the `ops` team.

The second example binds a queue with `x-match` set to `all-with-x`, so that the
`x-tenant` header is matched against `^acme-\d+$`. Two of its four messages are routed.

## Running the Example

``` sh
# all and any
bundle exec ruby ./example1.rb

# all-with-x
bundle exec ruby ./example2.rb
```

## Inspecting Queue States

To list bindings to the exchange and their arguments, use

``` shell
rabbitmqctl list_bindings source_name destination_name arguments | grep hrx
```

To list queues and the number of ready messages in them:

``` shell
rabbitmqctl list_queues name messages_ready
```
