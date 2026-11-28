# payments-service

[English](README.md) | Русский

Асинхронный процессинг платежей. API принимает платёж и в той же транзакции БД пишет событие в таблицу outbox.
Relay публикует событие в RabbitMQ. Consumer эмулирует платёжный шлюз, сохраняет результат и отправляет клиенту
webhook. Технические сбои повторяются через TTL-очереди; после 3 попыток сообщение уходит в dead-letter queue
(DLQ).

## Архитектура

```
client --POST--> API --(одна транзакция)--> payments + outbox  (PostgreSQL)
                                                  |
                                    relay (SELECT ... FOR UPDATE SKIP LOCKED)
                                                  | публикация с confirm
                                                  v
                                       RabbitMQ  payments.new
                                                  |
                                              consumer --> эмулятор шлюза
                                                  |        статус сохраняется в PostgreSQL
                                                  +--> webhook POST клиенту
                     сбой: payments.new.retry.N (TTL) --> payments.new ... --> payments.new.dlq
```

Сервисы в `compose.yaml`: `postgres`, `rabbitmq`, `migrate` (выполняет `alembic upgrade head` и завершается),
`api`, `relay`, `consumer` и `webhook-sink` (профили `e2e`, `loadtest`).

Сверх четырёх сервисов из задания три добавлены намеренно. `relay` — отдельный процесс: он не зависит от числа
воркеров uvicorn, перезапуск API его не прерывает, а несколько экземпляров безопасны благодаря `SKIP LOCKED`;
сам API от RabbitMQ не зависит вовсе. `migrate` гарантирует, что схема существует до старта любого сервиса.
`webhook-sink` — приёмник webhook для end-to-end теста и нагрузочных прогонов.

## Трактовки задания

Где формулировку задания можно понять по-разному, выбрано так:

- **«3 попытки»** — всего три, считая первую: обработка, затем повторы через 1 с и 2 с, затем DLQ
  (`MAX_ATTEMPTS=3`).
- **«10% ошибка» шлюза** — бизнес-отказ: статус `failed`, webhook отправляется, повтора нет. Отказ банка повтором
  не исправить. Повторяются технические сбои: webhook, недоступный шлюз, обрыв связи с БД (см. «Retry и DLQ»).
- **«X-API-Key для всех эндпоинтов»** — для всех эндпоинтов API (`/api/v1/*`); `/docs` и `/openapi.json` открыты,
  чтобы схему можно было посмотреть без ключа.
- **«Один consumer»** — один процесс; на этом держится гарантия одного webhook (см. «Известное ограничение»).
  Публикацию из outbox делает отдельный `relay`, обработку — только consumer.

## Быстрый старт

Нужен Docker с Compose, для тестов — [uv](https://docs.astral.sh/uv/).

```
cp .env.example .env
docker compose --profile e2e up -d --build --wait
```

API — на `localhost:8000`, приёмник webhook — на `localhost:8080`, панель управления RabbitMQ — на
`localhost:15672` (`guest` / `guest`). `.env` необязателен: у каждой переменной в compose тот же default.

Примеры (шлюз отвечает 2-5 с, поэтому сначала статус `pending`):

```
# создать платёж: 202, заголовок Location, статус pending
curl -i -X POST localhost:8000/api/v1/payments \
  -H 'X-API-Key: dev-api-key' -H 'Idempotency-Key: demo-1' -H 'Content-Type: application/json' \
  -d '{"amount":"100.50","currency":"RUB","description":"Order 42","metadata":{"order_id":42},"webhook_url":"http://webhook-sink:8080/webhook"}'

# тот же ключ, то же тело: 202 с тем же payment_id и текущим статусом
curl -i -X POST localhost:8000/api/v1/payments \
  -H 'X-API-Key: dev-api-key' -H 'Idempotency-Key: demo-1' -H 'Content-Type: application/json' \
  -d '{"amount":"100.50","currency":"RUB","description":"Order 42","metadata":{"order_id":42},"webhook_url":"http://webhook-sink:8080/webhook"}'

# тот же ключ, другое тело: 422 idempotency_key_reused
curl -i -X POST localhost:8000/api/v1/payments \
  -H 'X-API-Key: dev-api-key' -H 'Idempotency-Key: demo-1' -H 'Content-Type: application/json' \
  -d '{"amount":"200.00","currency":"RUB","description":"Order 42","metadata":{"order_id":42},"webhook_url":"http://webhook-sink:8080/webhook"}'

# прочитать платёж (payment_id — из первого ответа)
curl localhost:8000/api/v1/payments/<payment_id> -H 'X-API-Key: dev-api-key'

# что получил приёмник webhook
curl localhost:8080/deliveries
```

Остановить и очистить: `docker compose --profile e2e down -v`.

## API

`/api/v1/*` требует заголовок `X-API-Key` (один статический ключ). `/docs` и `/openapi.json` доступны без ключа.

| запрос | ответ |
|---|---|
| `POST /api/v1/payments` | `202` принят, `Location: /api/v1/payments/{id}`, тело `{payment_id, status, created_at}` |
| | `400` нет или неверный формат `Idempotency-Key` (1-255 видимых символов ASCII) |
| | `401` нет или неверный `X-API-Key` |
| | `422` невалидное тело или `idempotency_key_reused` (см. «Идемпотентность») |
| `GET /api/v1/payments/{id}` | `200` платёж, `404` неизвестный id, `401`, `422` id — не UUID |

Проверки идут в порядке 401, 400, 422.

Тело `POST`: `amount`, `currency` (`RUB`, `USD`, `EUR`, с учётом регистра), `description` (1-1000 символов),
`metadata` (объект, необязателен), `webhook_url` (`http` или `https`); неизвестные поля отклоняются.
`amount` — строка вида `"100.50"` (каноническая форма) или JSON-число; должно быть положительным, не больше 13
цифр до точки и 2 после. Число принимается только в этих пределах, потому что float точно хранит 15 значащих
цифр. `"1e2"`, `"NaN"`, `1.005` дают `422`. В ответах суммы всегда строки с двумя знаками после точки.

## Топология RabbitMQ

Все обменники `direct` и durable; все очереди classic и durable.

| обменник | назначение |
|---|---|
| `payments` | основной: сюда публикует relay; сюда же dead-letter из retry-очередей |
| `payments.retry` | сюда обработчик публикует повтор |
| `payments.dlx` | dead letters |

| очередь | привязка (обменник / routing key) | аргументы |
|---|---|---|
| `payments.new` | `payments` / `payments.new` | `x-dead-letter-exchange=payments.dlx`, `x-dead-letter-routing-key=payments.new.dlq` |
| `payments.new.retry.{n}`, n = 1..`MAX_ATTEMPTS`-1 | `payments.retry` / `payments.new.retry.{n}` | `x-message-ttl=RETRY_BASE_DELAY_MS * 2^(n-1)`, `x-dead-letter-exchange=payments`, `x-dead-letter-routing-key=payments.new` |
| `payments.new.dlq` | `payments.dlx` / `payments.new.dlq` | нет |

У retry-очередей нет потребителей: сообщение ждёт свой TTL и через dead-letter возвращается в `payments.new`.
Очередь на каждую попытку своя, потому что в одной общей очереди с TTL на сообщение сообщения истекают только в
голове очереди. По умолчанию задержки 1 с и 2 с.

Если меняешь `RETRY_BASE_DELAY_MS` на работающем RabbitMQ, сначала удали retry-очереди, иначе повторное объявление
упадёт с `PRECONDITION_FAILED` (отличается `x-message-ttl`).

## Идемпотентность

`Idempotency-Key` обязателен. Рядом с ключом сервис хранит `sha256` канонического тела запроса (сумма приведена к
двум знакам, ключи отсортированы, без пробелов). Вставка —
`INSERT ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING id`, поэтому параллельные запросы с одним ключом
создают один платёж. При конфликте сравнивается сохранённый хеш:

- хеш тот же: `202` с тем же `payment_id`, исходным `created_at` и текущим статусом;
- хеш другой: `422` с `{"detail": {"code": "idempotency_key_reused", "message": ...}}`. Так советует IETF draft
  «The Idempotency-Key HTTP Header Field», который оставляет 409 для запроса, который ещё выполняется.

Ключи глобальные и хранятся бессрочно.

## Семантика доставки

Конвейер — **at-least-once**. Клиентам стоит дедуплицировать webhook по `payment_id` (или `event_id`, он
детерминирован для платежа и его исхода). Дубли возможны в таких окнах:

- процесс умер после того, как webhook получил 2xx, и до commit `webhook_delivered_at`;
- webhook принят, но ответ не дошёл за таймаут;
- процесс умер между confirm брокера и ack при публикации в retry/DLQ: тогда сообщение лежит в retry-очереди и
  одновременно заново доставлено в `payments.new` (consumer идемпотентен, это безвредно);
- relay опубликовал событие и упал до отметки строки: событие публикуется ещё раз.

Шлюз вызывается под блокировкой строки (`SELECT ... FOR UPDATE`), поэтому дубли сообщений, обрабатываемые
параллельно, вызывают его один раз. Потеря соединения с брокером отменяет обработчики в работе; шаг settle от
этой отмены защищён, поэтому обработчик, уже вызвавший шлюз, всё равно сохраняет исход, и повторная доставка
находит его финальным. Если БД падает или процесс consumer умирает между вызовом шлюза и commit, транзакция
откатывается и при повторной доставке шлюз вызывается снова (видно в нагрузочном прогоне ниже на kill consumer).
Закрыть это окно может только настоящий шлюз с идемпотентностью по `idempotency_key`; эмулятор ключ принимает,
но не дедуплицирует.

Дубли одного события внутри одного процесса consumer сериализуются внутрипроцессной блокировкой по `payment_id`,
поэтому второй находит доставку выполненной и ничего не отправляет.

**Известное ограничение: один процесс consumer.** Задание требует один consumer, и сервис на это опирается.
При нескольких процессах consumer блокировка строки по-прежнему оставляет вызов шлюза единственным, но
снимается, как только исход закоммичен. Дубль в другом процессе может пройти проверку раньше, чем первый
закоммитит `webhook_delivered_at`, и webhook уйдёт дважды. `tests/test_known_limits.py` воспроизводит это
детерминированно и оставлен как strict `xfail`: он показывает пробел и громко упадёт, когда пробел закроют.
Закрыть его — значит держать блокировку строки и на время webhook (вторая короткая транзакция:
`SELECT ... FOR UPDATE`, проверить `webhook_delivered_at`, отправить, отметить, commit); лишних соединений не
нужно, строка лишь остаётся заблокированной на время HTTP-вызова.

Отказ шлюза — бизнес-исход: статус `failed`, webhook отправляется, повтора нет.

## Retry и DLQ

Повторяются: сбой webhook (не 2xx, таймаут, сеть), недоступность шлюза, потеря соединения с БД,
`ConnectionError`, `TimeoutError`. Обработчик заново публикует сообщение в `payments.retry` с
`x-attempt = n + 1` и `x-last-error`, ждёт confirm, затем делает ack. После `MAX_ATTEMPTS` попыток он
публикует в `payments.dlx` (`x-attempt`, `x-last-error`) и делает ack. Всё остальное (неразбираемое тело,
платёж не найден, ошибка в коде) отклоняется без requeue, и RabbitMQ переносит сообщение в `payments.new.dlq`
с заголовком `x-death`. Платёж сохраняет свой исход; не доставлен только webhook.

Посмотреть DLQ: открой `localhost:15672`, Queues, `payments.new.dlq`, Get messages (выбери «Nack message
requeue true», чтобы сообщения остались в очереди).

## Конкурентность

У RabbitMQ-подписчика FastStream нет `max_workers`. Каждое доставленное сообщение получает свою asyncio-задачу,
а число одновременно обрабатываемых ограничено `prefetch_count` канала, который берётся из `CONSUMER_PREFETCH`.
Обработчик держит соединение с БД, пока вызывает шлюз, поэтому `DB_POOL_SIZE` должен быть не меньше
`CONSUMER_PREFETCH`; иначе consumer отказывается стартовать. Оценка, а не замер: при 2-5 с на сообщение один
consumer с prefetch 16 обрабатывает около 16 / 3,5, примерно 4,5 платежа в секунду.

## Конфигурация

Переменные окружения (имя поля в верхнем регистре).

| переменная | по умолчанию | смысл |
|---|---|---|
| `DATABASE_URL` | `postgresql+asyncpg://payments:payments@localhost:5432/payments` | |
| `RABBITMQ_URL` | `amqp://guest:guest@localhost:5672/` | |
| `API_KEY` | обязательна | значение `X-API-Key` |
| `DB_POOL_SIZE` | `20` | пул SQLAlchemy; consumer требует `>= CONSUMER_PREFETCH` |
| `CONSUMER_PREFETCH` | `16` | сообщений одновременно в одном consumer |
| `MAX_ATTEMPTS` | `3` | попыток на сообщение, считая первую |
| `RETRY_BASE_DELAY_MS` | `1000` | задержка перед попыткой 2, дальше удваивается |
| `WEBHOOK_TIMEOUT_S` | `5.0` | |
| `GATEWAY_MIN_DELAY_S` / `GATEWAY_MAX_DELAY_S` | `2.0` / `5.0` | задержка эмулятора шлюза |
| `GATEWAY_SUCCESS_RATE` | `0.9` | |
| `GATEWAY_SEED` | не задан | seed генератора случайных чисел эмулятора |
| `RELAY_POLL_INTERVAL_S` | `0.5` | пауза relay, когда работы нет или публикация не удалась |
| `RELAY_BATCH_SIZE` | `100` | |
| `SINK_FAIL_RATE`, `SINK_SEED` | `0`, не задан | только для приёмника webhook |

Логи — один JSON-объект на строку в stdout (`ts`, `level`, `event`, поля).

## Тесты

```
uv sync
uv run pytest            # unit и интеграционные тесты; интеграционным нужен Docker (testcontainers)
uv run pytest -m e2e     # end to end; нужен: docker compose --profile e2e up -d --build --wait
uv run ruff check && uv run ruff format --check && uv run ty check && uv run mypy
```

Маркеры: `integration` поднимает контейнеры PostgreSQL 17 и RabbitMQ 4; `e2e` работает с запущенным стеком
compose. `uv run pytest` пропускает `e2e`.

## Нагрузочный тест

Замерено 2026-11-27 на одном ноутбуке (22 ядра, 30 ГБ RAM), весь стек в Docker Compose, locust на той же
машине. Это числа одного прогона каждый, а не бенчмарк.

**Корректность под нагрузкой и при сбоях.** Задержка шлюза укорочена, чтобы очередь разбиралась за секунды;
приёмник роняет 30% webhook. 50 пользователей на 60 с; на 20-й секунде перезапускается RabbitMQ, на 40-й consumer
убивается и запускается снова.

```
SINK_FAIL_RATE=0.3 GATEWAY_MIN_DELAY_S=0 GATEWAY_MAX_DELAY_S=0.1 docker compose --profile loadtest up -d --build --wait
LOADTEST_RUN_ID=run3 LOADTEST_KEYS_FILE=keys.jsonl uv run locust -f loadtest/locustfile.py \
  --host http://localhost:8000 --headless -u 50 -r 10 -t 60s
# тем временем: на 20 с `docker compose restart rabbitmq`; на 40 с `docker compose kill consumer && docker compose start consumer`
```

| что | результат |
|---|---|
| `POST /api/v1/payments` | 9290 запросов, 0 ошибок, 156 req/s, медиана 9 мс, p95 22 мс, p99 38 мс |
| очередь разобрана | через 4 с после остановки locust |
| reconcile 1-5, 7 | OK: 8562 платежа, 0 pending, outbox опубликован полностью, 8343 доставлено, 219 в DLQ (2,6%, ожидалось около 2,7%) |
| reconcile 6 | 13 платежей списаны дважды, все на kill consumer (убит между вызовом шлюза и commit); на перезапуске RabbitMQ — ни одного |
| webhook | 1 платёж получил два успешных webhook, на kill consumer (получен 2xx, процесс убит до отметки) |

До того как шаг settle защитили от отмены, тот же прогон давал 3 двойных списания на перезапуске RabbitMQ.
Сколько дублей даёт kill, зависит от того, сколько обработчиков в этот момент в работе (до prefetch).

Пока RabbitMQ лежал, API продолжал отвечать: с брокером он не общается. Relay и consumer переподключились сами
(без перезапуска контейнеров).

**Конкурентность.** Настоящая задержка шлюза (2-5 с), 40 платежей в очереди при остановленном consumer, затем
consumer запускается; время до доставки всех webhook.

| `CONSUMER_PREFETCH` | время | платежей в секунду |
|---|---|---|
| 1 | 142,3 с | 0,28 |
| 16 | 12,3 с | 3,25 |

При prefetch 16 в число входят старт consumer и неполная последняя волна (16 + 16 + 8), поэтому оно ниже оценки
16 / 3,5.

Запустить самому:

```
SINK_FAIL_RATE=0.3 docker compose --profile loadtest up -d --build --wait
export LOADTEST_RUN_ID=run1 LOADTEST_KEYS_FILE=keys.jsonl
uv run locust -f loadtest/locustfile.py --host http://localhost:8000
# когда закончится, дождись разбора очереди, затем:
docker compose logs --no-log-prefix consumer > consumer.log
DATABASE_URL=postgresql+asyncpg://payments:payments@localhost:5432/payments \
RABBITMQ_URL=amqp://guest:guest@localhost:5672/ \
uv run python -m payments.tools.reconcile --run-id run1 --keys-file keys.jsonl \
  --consumer-log consumer.log --sink-url http://localhost:8080 --timeout-s 120
```

В `locustfile.py` есть `UniqueKeyUser` (вес 9, уникальный ключ на запрос) и `DuplicateKeyUser` (вес 1, пять
запросов подряд с одним ключом). `reconcile` ждёт, пока платежи прогона выйдут из `pending`, затем проверяет
семь инвариантов и печатает `OK`/`FAIL` для каждого: платежи соответствуют принятым ключам; один `payment_id` на
ключ и нет 5xx; нет `pending`; outbox опубликован полностью; каждый платёж доставлен или в DLQ; ровно одна строка
лога `gateway_charge` на платёж; сообщения в DLQ имеют `x-attempt = MAX_ATTEMPTS` и принадлежат недоставленным
платежам. Бери `consumer.log` после разбора очередей, иначе инвариант 6 сообщит о ещё не обработанных платежах.
Если приёмник роняет 30% запросов, в DLQ ожидается около 0,3^3 = 2,7% платежей.

## Что можно улучшить

HMAC-подпись webhook; защита от SSRF через `webhook_url`; TTL для ключей идемпотентности; очистка старых строк
outbox; `LISTEN/NOTIFY` вместо опроса в relay; шлюз с настоящей идемпотентностью.

## Чего сервис не делает

Нет мультиарендности, пользователей и нескольких API-ключей (один статический ключ). Нет метрик и трассировки.
Нет настоящего платёжного шлюза. Webhook не подписываются и не ограничены публичными адресами. Ключи
идемпотентности и строки outbox никогда не удаляются.
