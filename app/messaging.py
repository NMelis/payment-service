"""RabbitMQ topology shared by the outbox relay (publisher) and the consumer.

    payments (direct) --payments.new--> [payments.new] --> consumer
        consumer fails, attempts left --> [payments.new.retry.<delay>] --TTL expires--> payments
        consumer fails, no attempts left --reject--> payments.dlx --> [payments.new.dlq]

Retry queues have no consumers: a message waits there for the queue TTL and is then
dead-lettered back to `payments.new`. One queue per delay, because RabbitMQ expires
messages only from the head of a queue: a short per-message TTL stuck behind a long one
would wait for it.
"""

from faststream.rabbit import Channel, ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

from app.config import Settings

PAYMENTS_NEW_ROUTING_KEY = "payments.new"
PAYMENTS_DLQ_ROUTING_KEY = "payments.new.dlq"
ATTEMPT_HEADER = "x-attempt"
# Seconds to wait for a publisher confirm. Without a limit, a broker that blocks publishers
# (memory or disk alarm) would hang the relay with its outbox rows locked.
PUBLISH_TIMEOUT = 10

PAYMENTS_EXCHANGE = RabbitExchange("payments", type=ExchangeType.DIRECT, durable=True)
DEAD_LETTER_EXCHANGE = RabbitExchange("payments.dlx", type=ExchangeType.DIRECT, durable=True)

PAYMENTS_QUEUE = RabbitQueue(
    PAYMENTS_NEW_ROUTING_KEY,
    durable=True,
    arguments={
        "x-dead-letter-exchange": DEAD_LETTER_EXCHANGE.name,
        "x-dead-letter-routing-key": PAYMENTS_DLQ_ROUTING_KEY,
    },
)
PAYMENTS_DLQ = RabbitQueue(PAYMENTS_DLQ_ROUTING_KEY, durable=True)


def retry_delay(attempt: int, base_delay: float) -> float:
    """Seconds to wait before the attempt that follows failed attempt number `attempt`."""
    return base_delay * 2 ** (attempt - 1)


def retry_queue(attempt: int, base_delay: float) -> RabbitQueue:
    delay_ms = round(retry_delay(attempt, base_delay) * 1000)
    # The delay is part of the name: queue arguments can't change after declaration,
    # so a new RETRY_BASE_DELAY gets new queues instead of a declaration error.
    return RabbitQueue(
        f"{PAYMENTS_NEW_ROUTING_KEY}.retry.{delay_ms}ms",
        durable=True,
        arguments={
            "x-message-ttl": delay_ms,
            "x-dead-letter-exchange": PAYMENTS_EXCHANGE.name,
            "x-dead-letter-routing-key": PAYMENTS_NEW_ROUTING_KEY,
        },
    )


def create_broker(settings: Settings) -> RabbitBroker:
    # Publisher confirms are on by default; on_return_raises makes an unroutable
    # message a publish error instead of a silent loss.
    return RabbitBroker(settings.rabbitmq_url, default_channel=Channel(on_return_raises=True))


async def declare_topology(broker: RabbitBroker, settings: Settings) -> None:
    """Idempotently declare exchanges, queues and bindings. Both sides call it on startup."""
    payments_exchange = await broker.declare_exchange(PAYMENTS_EXCHANGE)
    dead_letter_exchange = await broker.declare_exchange(DEAD_LETTER_EXCHANGE)

    payments_queue = await broker.declare_queue(PAYMENTS_QUEUE)
    await payments_queue.bind(payments_exchange, routing_key=PAYMENTS_NEW_ROUTING_KEY)

    dlq = await broker.declare_queue(PAYMENTS_DLQ)
    await dlq.bind(dead_letter_exchange, routing_key=PAYMENTS_DLQ_ROUTING_KEY)

    for attempt in range(1, settings.max_attempts):
        await broker.declare_queue(retry_queue(attempt, settings.retry_base_delay))
