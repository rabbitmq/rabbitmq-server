-define(NUM_PROTOCOL_COUNTERS, 8).

%% AMQP 1.0 transaction counters, registered as extra protocol counters of amqp10.
-define(TXN_DECLARED, ?NUM_PROTOCOL_COUNTERS + 1).
-define(TXN_COMMITTED, ?NUM_PROTOCOL_COUNTERS + 2).
-define(TXN_ROLLED_BACK, ?NUM_PROTOCOL_COUNTERS + 3).
-define(TXN_FAILED, ?NUM_PROTOCOL_COUNTERS + 4).

-define(AMQP10_TXN_COUNTERS,
        [
         {
          transactions_declared_total, ?TXN_DECLARED, counter,
          "Total number of transactions declared"
         },
         {
          transactions_committed_total, ?TXN_COMMITTED, counter,
          "Total number of transactions committed"
         },
         {
          transactions_rolled_back_total, ?TXN_ROLLED_BACK, counter,
          "Total number of transactions rolled back by the client, or because the "
          "control link or session ended while they were open"
         },
         {
          transactions_failed_total, ?TXN_FAILED, counter,
          "Total number of transactions whose commit was rejected"
         }
        ]).

%% Dead Letter counters:
%%
%% The following two counters are mutually exclusive because
%% dead-letter-strategy at-least-once is incompatible with overflow drop-head.
-define(MESSAGES_DEAD_LETTERED_MAXLEN, 1).
-define(MESSAGES_DEAD_LETTERED_CONFIRMED, 1).
-define(MESSAGES_DEAD_LETTERED_EXPIRED, 2).
-define(MESSAGES_DEAD_LETTERED_REJECTED, 3).
-define(MESSAGES_DEAD_LETTERED_DELIVERY_LIMIT, 4).

-define(MESSAGES_DEAD_LETTERED_MAXLEN_COUNTER,
        {messages_dead_lettered_maxlen_total, ?MESSAGES_DEAD_LETTERED_MAXLEN, counter,
         "Total number of messages dead-lettered due to overflow drop-head or reject-publish-dlx"
        }).

-define(MESSAGES_DEAD_LETTERED_CONFIRMED_COUNTER,
        {
         messages_dead_lettered_confirmed_total, ?MESSAGES_DEAD_LETTERED_CONFIRMED, counter,
         "Total number of messages dead-lettered and confirmed by target queues"
        }).

-define(MESSAGES_DEAD_LETTERED_EXPIRED_COUNTER,
        {
         messages_dead_lettered_expired_total, ?MESSAGES_DEAD_LETTERED_EXPIRED, counter,
         "Total number of messages dead-lettered due to message TTL exceeded"
        }).

-define(MESSAGES_DEAD_LETTERED_REJECTED_COUNTER,
        {
         messages_dead_lettered_rejected_total, ?MESSAGES_DEAD_LETTERED_REJECTED, counter,
         "Total number of messages dead-lettered due to basic.reject or basic.nack"
        }).

-define(MESSAGES_DEAD_LETTERED_DELIVERY_LIMIT_COUNTER,
        {
         messages_dead_lettered_delivery_limit_total, ?MESSAGES_DEAD_LETTERED_DELIVERY_LIMIT, counter,
         "Total number of messages dead-lettered due to delivery-limit exceeded"
        }).
