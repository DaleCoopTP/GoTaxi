# Команды и события Kafka

[Локальный стенд](../../README.md#getting-started) использует Redpanda. Контейнер
`topics` создаёт три топика по три партиции. В примерах используется `rpk` из
контейнера брокера. Значения сообщений передаются в JSON, время — в RFC 3339,
суммы — в целых рублях.

| Топик | Направление относительно Trip Service | Ключ | Назначение |
|---|---|---|---|
| `trip.commands.v1` | Вход | `driver_id` | Создать поездку |
| `trip.events.v1` | Выход | `trip_id` | Сообщить о завершении |
| `trip.commands.v1.dlq` | Выход | Исходный ключ | Сохранить отклонённую команду и причину |

<a name="verify-event"></a>

## Проверка публикации

После [примера с поездкой](../../docs/api.md#trip-example)
выполните команду в том же терминале. Она прочитает накопленные сообщения до
текущего конца топика и покажет события поездки `$id`.

```sh
docker compose exec -T redpanda rpk topic consume trip.events.v1 -X brokers=redpanda:9092 -o :end -f '%v\n' |
  jq --arg id "$id" 'select(.trip_id == $id)'
```

Если ответ пустой, повторите команду через секунду. Публикация асинхронна.
При длительной задержке [проверьте очередь в PostgreSQL](../schema.md#database-diagnostics).

## Событие завершения

При переходе в `completed` сервис в той же транзакции записывает событие
в `outbox_events`. Воркер публикует его с заголовками `event_type`, `event_id`
и `content-type: application/json`.

```json
{
  "event_id": "9f1d2c8e-4b3a-4c1f-8e2d-77c0b5a1e934",
  "event_type": "trip.completed",
  "trip_id": "1f0a9c62-4a1c-4f2e-9d33-2a4bb0f0b111",
  "user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c",
  "driver_id": "8860b315-ec86-42eb-a17c-7c163d721ff5",
  "price": 1450,
  "started_at": "2026-08-24T12:00:00Z",
  "finished_at": "2026-08-24T12:18:00Z",
  "occurred_at": "2026-08-24T12:18:00Z"
}
```

`occurred_at` совпадает с `finished_at`. При сбое между подтверждением брокера
и записью `published_at` воркер может повторить отправку. Потребитель должен
отсекать повторы по `event_id`, который сохраняется при каждой попытке.
[Как воркер выбирает и блокирует события](../../docs/architecture.md#transactional-outbox).

## Команда создания

Пример сообщения для `trip.commands.v1` с заголовком `content-type: application/json`.

```json
{
  "command_id": "3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73",
  "user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c",
  "driver_id": "8860b315-ec86-42eb-a17c-7c163d721ff5",
  "start_point": {"latitude": 59.9398, "longitude": 30.3146},
  "end_point": {"latitude": 59.9290, "longitude": 30.3626},
  "price": 1450,
  "issued_at": "2026-08-24T12:00:00Z"
}
```

Ключ сообщения должен совпадать с канонической строкой UUID из `driver_id`.
`issued_at` задаёт отправитель, а `started_at` — Trip Service. Новые поля
входящего JSON обработчик игнорирует. Для совместимости в пределах версии
сохраняйте имена, типы и смысл существующих полей.

### Проверка повторной доставки

Команда ниже дважды отправляет одно сообщение. Нужен `uuidgen`. Запускайте
на локальном стенде со свободным водителем из примера.

```sh
command_id=$(uuidgen)
driver=8860b315-ec86-42eb-a17c-7c163d721ff5
payload=$(jq -nc --arg id "$command_id" --arg driver "$driver" --arg now "$(date -u +%FT%TZ)" '{
  command_id: $id, driver_id: $driver, issued_at: $now,
  user_id: "5cb72c04-7650-45c9-a79b-bcdba0631e0c", price: 1450,
  start_point: {latitude: 59.9398, longitude: 30.3146},
  end_point: {latitude: 59.9290, longitude: 30.3626}
}')
printf '%s\n' "$payload" "$payload" | docker compose exec -T redpanda \
  rpk topic produce trip.commands.v1 -X brokers=redpanda:9092 -k "$driver" -H 'content-type:application/json'
```

После обработки сообщений найдите созданную поездку и завершите её, чтобы
освободить водителя. В `processed_commands` будет одна запись для этого ключа.

```sh
id=$(docker compose exec -T postgres psql -U tripgo -d tripgo -Atc \
  "SELECT trip_id FROM processed_commands WHERE command_id = '$command_id'")
printf '%s\n' "$id"
test -n "$id" && curl -fsS -X POST \
  "http://localhost:${HTTP_PORT:-8080}/api/v1/trips/$id/finish" | jq .status
```

Группа `trip-service` обрабатывает сообщения каждой партиции по порядку.
Запись `command_id`, создание поездки и добавление истории входят в одну
транзакцию. Для повторной команды сервис проверяет только факт обработки
идентификатора. Для каждой новой команды создавайте отдельный UUID.

<a name="dead-letter-queue"></a>

## Очередь ошибок

[Обработчик](../../internal/consumer/tripcommands/handler.go) отправляет в DLQ
исходные ключ, тело и заголовки. Он добавляет `dlq.reason`, `dlq.error`,
`dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset` и `dlq.occurred_at`.

| `dlq.reason` | Причина |
|---|---|
| `invalid_json` | JSON не удалось разобрать в структуру команды |
| `invalid_command` | Нарушены правила валидации или ключ не совпадает с водителем |
| `driver_busy` | У водителя есть активная поездка |
| `processing_error` | PostgreSQL отклонил данные с SQLSTATE класса `22` или `23` |

При недоступности БД или ошибке записи в DLQ потребитель не подтверждает
проблемное сообщение. Новая сессия продолжает с подтверждённых позиций.
[Тест отказа БД](../../internal/integration/kafka_outage_integration_test.go)
проверяет восстановление обработки.
