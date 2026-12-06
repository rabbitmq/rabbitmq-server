# RabbitMQ Headers Regex Exchange Type

This plugin adds an exchange type, `x-headers-regex`. It routes like the
headers exchange, except that string binding values are regular expressions
that the message header values must match.

For example, a binding with `team` set to `^[Tt]eam\d$` routes messages with a
`team` header of `Team3` or `team7`, but not `Team12`.

## Installation

This plugin ships with RabbitMQ. Like all other plugins, it must be enabled
before it can be used:

```bash
[sudo] rabbitmq-plugins enable rabbitmq_headers_regex_exchange
```

## Usage

Declare an exchange of type `"x-headers-regex"` and bind queues to it with
header arguments, the same way as with the headers exchange:

```java
channel.exchangeDeclare("teams", "x-headers-regex");

Map<String, Object> args = new HashMap<>();
args.put("x-match", "all");
args.put("team", "^[Tt]eam\\d$");
args.put("region", "^eu-");
channel.queueBind("eu-teams", "teams", "", args);
```

Binding arguments follow the headers exchange rules:

 * `x-match` is `all` (the default), `any`, `all-with-x` or `any-with-x`
 * A string value is a regular expression. Patterns are not anchored, so use `^` and `$` for a full match
 * A void value matches when the header is present
 * A value of any other type must be equal to the header value
 * Numeric and boolean header values are matched against patterns in their text form

Patterns use the [`re` module](https://www.erlang.org/doc/apps/stdlib/re.html) syntax.
A binding with an invalid pattern, or with a pattern larger than 512 bytes, is rejected.
Matching is bounded, so a pattern with excessive backtracking does not match
instead of blocking the channel.

Every message is matched against the patterns of all bindings of the exchange,
so routing cost grows with the number of bindings.

## Examples

Runnable examples are available in [Python](./examples/python/) and [Ruby](./examples/ruby/).

## License

See [LICENSE](./LICENSE).
