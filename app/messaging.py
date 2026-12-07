"""RabbitMQ topology shared by the outbox relay (publisher) and the consumer."""

PAYMENTS_EXCHANGE_NAME = "payments"
PAYMENTS_NEW_ROUTING_KEY = "payments.new"
