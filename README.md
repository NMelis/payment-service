# Payment service

Микросервис асинхронной обработки платежей: принимает платёж по API, обрабатывает его через
эмулятор платёжного шлюза и сообщает результат клиенту webhook'ом.

**Стек:** Python 3.12, FastAPI, Pydantic v2, SQLAlchemy 2.0 (async, asyncpg), PostgreSQL,
RabbitMQ (FastStream), Alembic, Docker Compose, uv.

## Архитектура

```
              ┌──────────── одна транзакция ────────────┐
POST /payments│ INSERT payments  +  INSERT outbox        │──► 202 Accepted
              └──────────────────────────────────────────┘
                                    │
outbox-relay: SELECT … FOR UPDATE SKIP LOCKED → publish (publisher confirms) → published_at
                                    │
                                    ▼
          exchange "payments" ──payments.new──► queue payments.new ──► consumer
                    ▲                                    │
                    │ TTL истёк                          ├─ успех ─────────────────────► ack
          payments.new.retry.2000ms ◄────────────────────┤─ ошибка, попытка 1
          payments.new.retry.4000ms ◄────────────────────┤─ ошибка, попытка 2
                                                         └─ ошибка, попытка 3 ─ reject ─►
                                       exchange "payments.dlx" ──► queue payments.new.dlq
```

| Сервис         | Что делает                                                                  |
|----------------|-----------------------------------------------------------------------------|
| `postgres`     | Таблицы `payments` и `outbox`                                               |
| `rabbitmq`     | Брокер, UI на http://localhost:15672 (guest / guest)                        |
| `migrate`      | `alembic upgrade head`, отрабатывает один раз до старта остальных           |
| `api`          | FastAPI, http://localhost:8000/docs                                         |
| `outbox-relay` | Переносит события из `outbox` в RabbitMQ                                    |
| `consumer`     | Обрабатывает платёж, сохраняет статус, отправляет webhook, ретраи и DLQ     |
| `webhook-sink` | Тестовый «мерчант» для демонстрации, http://localhost:9000/webhooks         |

## Запуск

```bash
docker compose up -d --build
```

API-ключ по умолчанию `dev-secret-key`. Ключ и порты можно поменять в `.env`
(шаблон в `.env.example`).

## Примеры

Создать платёж:

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H 'X-API-Key: dev-secret-key' \
  -H 'Idempotency-Key: order-42' \
  -H 'Content-Type: application/json' \
  -d '{
        "amount": "1500.00",
        "currency": "RUB",
        "description": "Order #42",
        "metadata": {"order_id": 42},
        "webhook_url": "http://webhook-sink:9000/webhooks/ok"
      }'
```

```
HTTP/1.1 202 Accepted
{"payment_id":"4fad38cc-…","status":"pending","created_at":"2026-12-07T14:34:24.610007Z"}
```

Повтор того же запроса с тем же `Idempotency-Key` вернёт тот же платёж (202 и заголовок
`Idempotent-Replayed: true`); новый платёж при этом не создаётся. Тот же ключ с другим телом
вернёт `409 Conflict`.

Получить платёж (через 2–5 секунд статус станет `succeeded` или `failed`):

```bash
curl http://localhost:8000/api/v1/payments/<payment_id> -H 'X-API-Key: dev-secret-key'
```

```json
{
  "id": "4fad38cc-…",
  "amount": "1500.00",
  "currency": "RUB",
  "description": "Order #42",
  "metadata": {"order_id": 42},
  "status": "succeeded",
  "idempotency_key": "order-42",
  "webhook_url": "http://webhook-sink:9000/webhooks/ok",
  "created_at": "2026-12-07T14:34:24.610007Z",
  "processed_at": "2026-12-07T14:34:27.811282Z"
}
```

Webhook, который получит клиент (`POST` на `webhook_url`):

```json
{"payment_id": "4fad38cc-…", "status": "succeeded", "amount": "1500.00",
 "currency": "RUB", "processed_at": "2026-12-07T14:34:27.811282Z"}
```

### Ретраи и DLQ

У `webhook-sink` три режима, их задаёт путь в `webhook_url`:

| `webhook_url`                           | Поведение                         | Что увидеть                                     |
|-----------------------------------------|-----------------------------------|-------------------------------------------------|
| `http://webhook-sink:9000/webhooks/ok`    | всегда 200                        | одна доставка                                   |
| `http://webhook-sink:9000/webhooks/flaky` | 500, 500, затем 200               | три доставки с паузами 2 с и 4 с                |
| `http://webhook-sink:9000/webhooks/fail`  | всегда 500                        | три доставки, затем сообщение в `payments.new.dlq` |

```bash
curl http://localhost:9000/webhooks          # что получил «мерчант»
docker compose logs -f consumer              # попытки и уход в DLQ
```

Очереди и сообщения в DLQ видны в UI RabbitMQ: http://localhost:15672/#/queues.

### Outbox: брокер недоступен

```bash
docker compose stop rabbitmq
# создать платёж: API отвечает 202, событие остаётся в outbox
docker compose exec postgres psql -U payments -c \
  "select id, published_at from outbox where published_at is null"
docker compose start rabbitmq
# relay переподключается и публикует событие, платёж обрабатывается
```

## Тесты

Тесты работают с настоящими PostgreSQL и RabbitMQ, потому что TTL, DLX и блокировки строк
не проверить на моках. Для тестов создаются отдельная база и отдельный vhost
(`payments_test`), поэтому запущенный сервис они не трогают.

```bash
docker compose up -d postgres rabbitmq
uv sync
uv run pytest
```

Если порты Postgres или RabbitMQ на хосте изменены, укажите `DATABASE_URL` и `RABBITMQ_URL`
(а если менялся порт management UI, то и `RABBITMQ_MANAGEMENT_PORT`) в `.env`.

Покрыто:
- **API:** идемпотентность, в том числе 10 одновременных запросов с одним ключом, 409,
  валидация, 401, 404;
- **relay:** публикация и пометка событий, батчи, неотправляемое сообщение остаётся в outbox,
  подтверждённые до сбоя события не публикуются повторно, параллельные relay'и не публикуют
  одно событие дважды;
- **обработка:** повторная доставка не списывает деньги второй раз, два одновременных дубля
  сходятся на одном результате;
- **consumer с RabbitMQ:** ретраи с экспоненциальной задержкой, DLQ после трёх попыток, битые
  сообщения и сбой публикации ретрая уходят в DLQ сразу, платежи обрабатываются параллельно;
- **сквозной сценарий:** API → outbox → relay → RabbitMQ → consumer → webhook.

## Решения и компромиссы

**Outbox.** Платёж и событие `outbox` пишутся в одной транзакции. Поэтому не бывает ситуации
«платёж есть, а события нет» и наоборот. Relay — отдельный процесс:
- берёт пачку через `FOR UPDATE SKIP LOCKED`, поэтому несколько реплик не мешают друг другу
  и не публикуют одно событие дважды;
- публикует с publisher confirms и `mandatory`; сообщение, которое брокер вернул как
  недоставляемое, считается ошибкой, а не тихо теряется (в FastStream по умолчанию
  `on_return_raises=False`);
- только после этого ставит `published_at`;
- если публикация упала посреди пачки, события, уже подтверждённые брокером, всё равно
  фиксируются как опубликованные: при повторе дублей меньше;
- ждёт подтверждения не дольше 10 с: брокер, который заблокировал публикации (alarm по
  памяти или диску), не держит транзакцию и блокировки строк вечно;
- пока брокер или БД недоступны, увеличивает паузу между попытками (до 10 с).

Гарантия доставки — **at-least-once**: если relay упадёт между публикацией и коммитом,
пачка уйдёт повторно. Поэтому consumer идемпотентный.

**Идемпотентность API.** На `idempotency_key` стоит уникальный индекс, вставка идёт через
`INSERT … ON CONFLICT DO NOTHING`. Гонку двух одновременных запросов решает база, а не
проверка «SELECT, потом INSERT». Вместе с платежом хранится SHA-256 нормализованного тела
запроса (`100` и `100.00` считаются одинаковыми): так повтор запроса отличается от
переиспользования ключа под другой платёж (409). На повтор возвращается текущее состояние
платежа.

**Идемпотентный consumer.** Сообщение несёт только `payment_id`, данные берутся из БД.
- Шлюз вызывается, только пока платёж в статусе `pending`.
- Статус обновляется условным `UPDATE … WHERE status = 'pending'`: из двух одновременных
  дублей запишет результат только первый.
- Webhook отправляется после коммита статуса. Поэтому ретрай не вызывает шлюз повторно,
  а только переотправляет webhook.
- Webhook'и тоже at-least-once: клиент дедуплицирует их по `payment_id`.

**10% отказов шлюза — это бизнес-результат, а не ошибка.** Платёж получает статус `failed`,
клиенту уходит webhook. Ретраятся только технические сбои: webhook ответил не 2xx или
по таймауту, недоступна БД.

**Ретраи через брокер, а не `sleep` в обработчике.** При ошибке сообщение публикуется в
delay-очередь с TTL (без consumer'ов) и подтверждается (ack). Когда TTL истекает, RabbitMQ
через DLX возвращает сообщение в `payments.new`. Номер попытки хранится в заголовке
`x-attempt`.
- Обработчик не занят во время паузы, отложенные ретраи переживают рестарт consumer'а.
- На каждую задержку своя очередь: RabbitMQ снимает просроченные сообщения только с головы
  очереди, поэтому в одной общей очереди сообщение с коротким TTL ждало бы сообщение с
  длинным.
- Задержка входит в имя очереди. Аргументы очереди нельзя поменять после объявления,
  поэтому новая `RETRY_BASE_DELAY` просто создаёт новые очереди.
- Если опубликовать ретрай не удалось, сообщение уходит в DLQ, откуда его можно переиграть.
  Вернуть его в очередь (nack с requeue) нельзя: RabbitMQ доставил бы его заново сразу же,
  и получился бы бесконечный цикл без паузы.

**DLQ.** Очередь `payments.new` объявлена с `x-dead-letter-exchange`. После последней попытки
сообщение отклоняется (reject), и RabbitMQ сам перекладывает его в `payments.new.dlq` вместе
с заголовком `x-death`. Сообщения, которые ретрай не исправит (невалидный JSON, платёж не
найден), уходят туда сразу.

**«3 попытки»** — это три попытки всего: первая и два ретрая с паузами 2 с и 4 с
(`RETRY_BASE_DELAY · 2^(n-1)`). Число задаётся через `MAX_ATTEMPTS`.

**Параллельность.** Эмуляция занимает 2–5 секунд, поэтому consumer обрабатывает до
`CONSUMER_PREFETCH` сообщений одновременно. Пока шлюз «думает», соединение с БД не
удерживается.

### Что я бы добавил в продакшене

- Ключ идемпотентности для настоящего шлюза (`payment_id`): тогда два одновременных дубля
  не спишут деньги дважды и на стороне шлюза. Сейчас эмулятор может вызваться дважды, но в
  БД и в webhook'ах результат всегда один.
- HMAC-подпись webhook'ов и защиту от SSRF: сейчас `webhook_url` может указывать во
  внутреннюю сеть.
- Очистку опубликованных записей `outbox` (по крону или партиционированием).
- `LISTEN/NOTIFY` вместо поллинга outbox, если важна задержка меньше `OUTBOX_POLL_INTERVAL`.
- Отдельный ключ идемпотентности на каждого клиента (сейчас API-ключ один, и уникальность
  ключа глобальная).
- Метрики (длина DLQ, отставание outbox), алерты, трейсинг; quorum-очереди для
  отказоустойчивости RabbitMQ.

## Конфигурация

Переменные окружения (см. `app/config.py`):

| Переменная               | По умолчанию | Описание                                          |
|--------------------------|--------------|---------------------------------------------------|
| `API_KEY`                | — (обязательна для API) | Значение заголовка `X-API-Key`         |
| `DATABASE_URL`           | localhost    | `postgresql+asyncpg://…`                          |
| `RABBITMQ_URL`           | localhost    | `amqp://…`                                        |
| `OUTBOX_POLL_INTERVAL`   | `0.5`        | Пауза relay, когда новых событий нет, сек         |
| `OUTBOX_BATCH_SIZE`      | `100`        | Событий за одну транзакцию relay                  |
| `GATEWAY_MIN_DELAY` / `GATEWAY_MAX_DELAY` | `2` / `5` | Время «обработки» в шлюзе, сек    |
| `GATEWAY_SUCCESS_RATE`   | `0.9`        | Доля успешных платежей                            |
| `CONSUMER_PREFETCH`      | `10`         | Сколько платежей обрабатывается одновременно     |
| `MAX_ATTEMPTS`           | `3`          | Попыток до ухода в DLQ                            |
| `RETRY_BASE_DELAY`       | `2`          | Пауза перед ретраем N: `base · 2^(N-1)`, сек      |
| `WEBHOOK_TIMEOUT`        | `5`          | Таймаут запроса webhook, сек                      |

## Структура

```
app/
  api/            FastAPI: приложение, зависимости (API-ключ, сессия БД), роуты
  services/       payments.py: создание платежа + outbox; processing.py: обработка
                  и webhook; gateway.py: эмулятор шлюза
  workers/        outbox_relay.py, consumer.py: точки входа фоновых процессов
  messaging.py    топология RabbitMQ: exchange'и, очереди, DLX/DLQ, retry-очереди
  models.py       SQLAlchemy-модели payments и outbox
  schemas.py      Pydantic-схемы API, событий и webhook'а
migrations/       Alembic
tools/            webhook_sink.py: тестовый «мерчант» для демонстрации
tests/            интеграционные тесты (PostgreSQL + RabbitMQ)
```
