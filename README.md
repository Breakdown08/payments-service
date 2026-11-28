# payments-service

English | [Русский](README.ru.md)

Asynchronous payment processing. The API accepts a payment and, in the same database transaction, writes an
event to an outbox table. A relay publishes the event to RabbitMQ. A consumer emulates a payment gateway,
stores the outcome and sends a webhook to the client. Technical failures are retried through TTL queues;
after 3 attempts the message goes to a dead-letter queue (DLQ).

## Architecture

```
client --POST--> API --(one transaction)--> payments + outbox  (PostgreSQL)
                                                  |
                                    relay (SELECT ... FOR UPDATE SKIP LOCKED)
                                                  | publish with confirm
                                                  v
                                       RabbitMQ  payments.new
                                                  |
                                              consumer --> gateway emulator
                                                  |        status saved in PostgreSQL
                                                  +--> webhook POST to the client
                     failure: payments.new.retry.N (TTL) --> payments.new ... --> payments.new.dlq
```

Services in `compose.yaml`: `postgres`, `rabbitmq`, `migrate` (runs `alembic upgrade head`, then exits),
`api`, `relay`, `consumer`, and `webhook-sink` (profiles `e2e`, `loadtest`).

Beyond the four services the task names, three are added on purpose. `relay` is a separate process so it does
not depend on the number of uvicorn workers, an API restart does not interrupt it, and several instances are
safe thanks to `SKIP LOCKED`; the API does not depend on RabbitMQ at all. `migrate` makes the schema exist
before any service starts. `webhook-sink` is a receiver for the end-to-end test and load runs.

## Interpretations of the task

Where the task can be read more than one way, this is the choice made:

- **"3 attempts"** means three in total, the first included: processing, then retries after 1 s and 2 s, then
  the DLQ (`MAX_ATTEMPTS=3`).
- **The gateway's "10% error"** is a business decline: status `failed`, the webhook is sent, no retry. A retry
  cannot fix a declined payment. Technical failures are retried: webhook, gateway unavailable, lost database
  connection (see Retry and DLQ).
- **"X-API-Key for all endpoints"** covers the API endpoints (`/api/v1/*`); `/docs` and `/openapi.json` stay
  open so the schema can be read without a key.
- **"One consumer"** means one process; the single-webhook guarantee relies on it (see Known limit). Publishing
  from the outbox is done by a separate `relay`, processing only by the consumer.

## Quick start

Needs Docker with Compose and, for tests, [uv](https://docs.astral.sh/uv/).

```
cp .env.example .env
docker compose --profile e2e up -d --build --wait
```

The API is on `localhost:8000`, the webhook sink on `localhost:8080`, the RabbitMQ management UI on
`localhost:15672` (`guest` / `guest`). `.env` is optional: every variable has the same default in compose.

Examples (the gateway takes 2-5 s, so the status is `pending` at first):

```
# create a payment: 202, Location header, status pending
curl -i -X POST localhost:8000/api/v1/payments \
  -H 'X-API-Key: dev-api-key' -H 'Idempotency-Key: demo-1' -H 'Content-Type: application/json' \
  -d '{"amount":"100.50","currency":"RUB","description":"Order 42","metadata":{"order_id":42},"webhook_url":"http://webhook-sink:8080/webhook"}'

# same key, same body: 202 with the same payment_id and the current status
curl -i -X POST localhost:8000/api/v1/payments \
  -H 'X-API-Key: dev-api-key' -H 'Idempotency-Key: demo-1' -H 'Content-Type: application/json' \
  -d '{"amount":"100.50","currency":"RUB","description":"Order 42","metadata":{"order_id":42},"webhook_url":"http://webhook-sink:8080/webhook"}'

# same key, different body: 422 idempotency_key_reused
curl -i -X POST localhost:8000/api/v1/payments \
  -H 'X-API-Key: dev-api-key' -H 'Idempotency-Key: demo-1' -H 'Content-Type: application/json' \
  -d '{"amount":"200.00","currency":"RUB","description":"Order 42","metadata":{"order_id":42},"webhook_url":"http://webhook-sink:8080/webhook"}'

# read it back (use the payment_id from the first response)
curl localhost:8000/api/v1/payments/<payment_id> -H 'X-API-Key: dev-api-key'

# what the webhook receiver got
curl localhost:8080/deliveries
```

Stop and wipe: `docker compose --profile e2e down -v`.

## API

`/api/v1/*` needs the `X-API-Key` header (a single static key). `/docs` and `/openapi.json` need no key.

| request | response |
|---|---|
| `POST /api/v1/payments` | `202` accepted, `Location: /api/v1/payments/{id}`, body `{payment_id, status, created_at}` |
| | `400` missing or malformed `Idempotency-Key` (1-255 visible ASCII characters) |
| | `401` missing or wrong `X-API-Key` |
| | `422` invalid body, or `idempotency_key_reused` (see Idempotency) |
| `GET /api/v1/payments/{id}` | `200` payment, `404` unknown id, `401`, `422` id is not a UUID |

Checks run in the order 401, 400, 422.

Body of `POST`: `amount`, `currency` (`RUB`, `USD`, `EUR`, case sensitive), `description` (1-1000 chars),
`metadata` (object, optional), `webhook_url` (`http` or `https`); unknown fields are rejected.
`amount` is a string such as `"100.50"` (canonical form) or a JSON number; it must be positive, with at most 13
digits before the point and 2 after. A number is accepted only inside those limits, because a float keeps
15 significant digits exactly. `"1e2"`, `"NaN"`, `1.005` give `422`. Amounts in responses are always strings
with two decimals.

## RabbitMQ topology

All exchanges are `direct` and durable; all queues are classic and durable.

| exchange | purpose |
|---|---|
| `payments` | main: relay publishes here; retry queues dead-letter here |
| `payments.retry` | the handler publishes here to retry |
| `payments.dlx` | dead letters |

| queue | binding (exchange / routing key) | arguments |
|---|---|---|
| `payments.new` | `payments` / `payments.new` | `x-dead-letter-exchange=payments.dlx`, `x-dead-letter-routing-key=payments.new.dlq` |
| `payments.new.retry.{n}`, n = 1..`MAX_ATTEMPTS`-1 | `payments.retry` / `payments.new.retry.{n}` | `x-message-ttl=RETRY_BASE_DELAY_MS * 2^(n-1)`, `x-dead-letter-exchange=payments`, `x-dead-letter-routing-key=payments.new` |
| `payments.new.dlq` | `payments.dlx` / `payments.new.dlq` | none |

Retry queues have no consumers: a message waits for its TTL and is dead-lettered back to `payments.new`. There
is one queue per attempt because with one shared queue and per-message TTL, messages expire only at the head of
the queue. With the defaults the delays are 1 s and 2 s.

If you change `RETRY_BASE_DELAY_MS` on a running RabbitMQ, delete the retry queues first, otherwise the
redeclaration fails with `PRECONDITION_FAILED` (`x-message-ttl` differs).

## Idempotency

`Idempotency-Key` is required. The service stores `sha256` of the canonical request body (amount normalised to
two decimals, sorted keys, no whitespace) next to the key. The insert is
`INSERT ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING id`, so concurrent requests with one key create
one payment. On conflict the stored hash is compared:

- same hash: `202` with the same `payment_id`, the original `created_at` and the current status;
- different hash: `422` with `{"detail": {"code": "idempotency_key_reused", "message": ...}}`. This follows the
  IETF draft "The Idempotency-Key HTTP Header Field", which reserves 409 for a request that is still running.

Keys are global and kept forever.

## Delivery semantics

The pipeline is **at-least-once**. Clients should deduplicate webhooks by `payment_id` (or `event_id`, which
is deterministic for a payment and its outcome). Duplicates are possible in these windows:

- the process dies after the webhook got a 2xx and before `webhook_delivered_at` is committed;
- the webhook was accepted but the response timed out;
- the process dies between the broker confirm and the ack in a retry/DLQ publication: the message is then in
  the retry queue and also redelivered to `payments.new` (the consumer is idempotent, so this is harmless);
- the relay publishes, then fails before marking the row: the event is published again.

The gateway is called under a row lock (`SELECT ... FOR UPDATE`), so duplicate messages processed in parallel
call it once. A lost broker connection cancels the handlers in flight; the settle step is shielded from that
cancellation, so a handler that has already called the gateway still commits the outcome and the redelivery
finds it final. If the database fails or the consumer process dies between the gateway call and the commit,
the transaction rolls back and the gateway is called again on redelivery (seen in the load run below on the
consumer kill). Only a real gateway with idempotency by `idempotency_key` can close that
window; the emulator accepts the key but does not deduplicate.

Duplicates of one event inside a single consumer process are serialised by an in-process lock per
`payment_id`, so the second one finds the delivery done and sends nothing.

**Known limit: one consumer process.** The task asks for a single consumer, and the service relies on it.
With several consumer processes the row lock still keeps the gateway call single, but it is released once
the outcome is committed. A duplicate handled by another process can then pass the check before the first
one commits `webhook_delivered_at`, and the webhook is sent twice. `tests/test_known_limits.py` reproduces
this deterministically and is kept as a strict `xfail`: it shows the gap and fails loudly once the gap is
closed. Closing it means holding the row lock through the webhook as well (a second short transaction:
`SELECT ... FOR UPDATE`, check `webhook_delivered_at`, send, mark, commit); it needs no extra connections,
only keeps the row locked for the duration of the HTTP call.

A gateway decline is a business outcome: status `failed`, webhook is sent, no retry.

## Retry and DLQ

Retryable: webhook failure (non-2xx, timeout, network), gateway unavailable, lost database connection,
`ConnectionError`, `TimeoutError`. The handler republishes the message to `payments.retry` with
`x-attempt = n + 1` and `x-last-error`, waits for the confirm, then acks. After `MAX_ATTEMPTS` attempts it
publishes to `payments.dlx` (`x-attempt`, `x-last-error`) and acks. Anything else (unparsable body, payment
not found, a bug) is rejected without requeue, and RabbitMQ moves it to `payments.new.dlq` with an `x-death`
header. The payment keeps its outcome; only the webhook is undelivered.

To look at the DLQ: open `localhost:15672`, Queues, `payments.new.dlq`, Get messages (use "Nack message
requeue true" so they stay in the queue).

## Concurrency

FastStream's RabbitMQ subscriber has no `max_workers`. Each delivered message gets its own asyncio task, and
the number in flight is limited by the channel's `prefetch_count`, set from `CONSUMER_PREFETCH`. A handler
holds a database connection while it calls the gateway, so `DB_POOL_SIZE` must be at least
`CONSUMER_PREFETCH`; the consumer refuses to start otherwise. Estimate, not a measurement: at 2-5 s per message
one consumer with prefetch 16 handles about 16 / 3.5, roughly 4.5 payments per second.

## Configuration

Environment variables (field name in upper case).

| variable | default | meaning |
|---|---|---|
| `DATABASE_URL` | `postgresql+asyncpg://payments:payments@localhost:5432/payments` | |
| `RABBITMQ_URL` | `amqp://guest:guest@localhost:5672/` | |
| `API_KEY` | required | value of `X-API-Key` |
| `DB_POOL_SIZE` | `20` | SQLAlchemy pool; consumer needs `>= CONSUMER_PREFETCH` |
| `CONSUMER_PREFETCH` | `16` | messages handled at once by one consumer |
| `MAX_ATTEMPTS` | `3` | attempts per message, the first included |
| `RETRY_BASE_DELAY_MS` | `1000` | delay before attempt 2, then doubles |
| `WEBHOOK_TIMEOUT_S` | `5.0` | |
| `GATEWAY_MIN_DELAY_S` / `GATEWAY_MAX_DELAY_S` | `2.0` / `5.0` | emulated gateway latency |
| `GATEWAY_SUCCESS_RATE` | `0.9` | |
| `GATEWAY_SEED` | unset | seed of the emulator's random generator |
| `RELAY_POLL_INTERVAL_S` | `0.5` | relay pause when idle or after a failed publish |
| `RELAY_BATCH_SIZE` | `100` | |
| `SINK_FAIL_RATE`, `SINK_SEED` | `0`, unset | webhook sink only |

Logs are one JSON object per line on stdout (`ts`, `level`, `event`, fields).

## Tests

```
uv sync
uv run pytest            # unit and integration tests; integration needs Docker (testcontainers)
uv run pytest -m e2e     # end to end; needs: docker compose --profile e2e up -d --build --wait
uv run ruff check && uv run ruff format --check && uv run ty check && uv run mypy
```

Markers: `integration` starts PostgreSQL 17 and RabbitMQ 4 containers; `e2e` talks to the running compose
stack. `uv run pytest` skips `e2e`.

## Load test

Measured on 2026-11-27 on one laptop (22 cores, 30 GB RAM), the whole stack in Docker Compose, locust on the
same machine. These are numbers from one run each, not a benchmark.

**Correctness under load and failures.** The gateway delay is shortened so the queue drains in seconds; the
sink fails 30% of webhooks. 50 users for 60 s; RabbitMQ is restarted at 20 s, the consumer is killed and
started again at 40 s.

```
SINK_FAIL_RATE=0.3 GATEWAY_MIN_DELAY_S=0 GATEWAY_MAX_DELAY_S=0.1 docker compose --profile loadtest up -d --build --wait
LOADTEST_RUN_ID=run3 LOADTEST_KEYS_FILE=keys.jsonl uv run locust -f loadtest/locustfile.py \
  --host http://localhost:8000 --headless -u 50 -r 10 -t 60s
# meanwhile: at 20 s `docker compose restart rabbitmq`; at 40 s `docker compose kill consumer && docker compose start consumer`
```

| what | result |
|---|---|
| `POST /api/v1/payments` | 9290 requests, 0 failures, 156 req/s, median 9 ms, p95 22 ms, p99 38 ms |
| drained | 4 s after locust stopped |
| reconcile 1-5, 7 | OK: 8562 payments, 0 pending, outbox fully published, 8343 delivered, 219 in the DLQ (2.6%, expected about 2.7%) |
| reconcile 6 | 13 payments charged twice, all at the consumer kill (killed between the gateway call and the commit); none at the RabbitMQ restart |
| webhooks | 1 payment got two successful webhooks, at the consumer kill (2xx received, process killed before the mark) |

Before the settle step was shielded, the same run had 3 payments charged twice at the RabbitMQ restart. How
many duplicates a kill produces depends on how many handlers are mid-flight at that moment (up to the
prefetch).

The API kept answering while RabbitMQ was down: it does not talk to the broker. The relay and the consumer
reconnected by themselves (no container restarts).

**Concurrency.** Real gateway delay (2-5 s), 40 payments queued while the consumer is stopped, then the
consumer is started; time until every webhook is delivered.

| `CONSUMER_PREFETCH` | time | payments per second |
|---|---|---|
| 1 | 142.3 s | 0.28 |
| 16 | 12.3 s | 3.25 |

At prefetch 16 the figure includes the consumer start and a partial last wave (16 + 16 + 8), so it is below the
16 / 3.5 estimate.

To run it yourself:

```
SINK_FAIL_RATE=0.3 docker compose --profile loadtest up -d --build --wait
export LOADTEST_RUN_ID=run1 LOADTEST_KEYS_FILE=keys.jsonl
uv run locust -f loadtest/locustfile.py --host http://localhost:8000
# when it is over, wait for the queue to drain, then:
docker compose logs --no-log-prefix consumer > consumer.log
DATABASE_URL=postgresql+asyncpg://payments:payments@localhost:5432/payments \
RABBITMQ_URL=amqp://guest:guest@localhost:5672/ \
uv run python -m payments.tools.reconcile --run-id run1 --keys-file keys.jsonl \
  --consumer-log consumer.log --sink-url http://localhost:8080 --timeout-s 120
```

`locustfile.py` has `UniqueKeyUser` (weight 9, unique key per request) and `DuplicateKeyUser` (weight 1, five
consecutive requests share one key). `reconcile` waits until the run's payments leave `pending`, then checks
seven invariants and prints `OK`/`FAIL` for each: payments match accepted keys; one `payment_id` per key and no
5xx; no `pending`; the outbox is fully published; every payment is delivered or in the DLQ; exactly one
`gateway_charge` log line per payment; DLQ messages have `x-attempt = MAX_ATTEMPTS` and belong to undelivered
payments. Take `consumer.log` after the queues drain, or invariant 6 reports payments not yet processed. With a
sink failing 30% of requests, about 0.3^3 = 2.7% of payments are expected in the DLQ.

## What could be improved

HMAC signature of webhooks; protection against SSRF through `webhook_url`; TTL for idempotency keys; cleaning
old outbox rows; `LISTEN/NOTIFY` instead of polling in the relay; a gateway with real idempotency.

## What it does not do

No multi-tenancy, users or several API keys (one static key). No metrics or tracing. No real payment gateway.
Webhooks are neither signed nor restricted to public addresses. Idempotency keys and outbox rows are never
deleted.
