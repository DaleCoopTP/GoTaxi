# HTTP и gRPC

[Запуск стенда](../README.md#getting-started) · [OpenAPI](../contracts/openapi/trip-service.openapi.yaml) · [Protobuf](../contracts/proto/trip/v1/trip_service.proto) · [Команды Kafka](../contracts/events/README.md)

<a name="trip-example"></a>

## Поездка за четыре запроса

После запуска стенда выполните команды в одном терминале. Понадобятся `curl` и `jq`.
Первый запрос создаёт поездку, второй добавляет точку, третий читает маршрут,
четвёртый завершает поездку.

```sh
base="http://localhost:${HTTP_PORT:-8080}/api/v1/trips"
trip=$(curl -fsS "$base" -H 'Content-Type: application/json' -d '{
  "user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c",
  "driver_id": "8860b315-ec86-42eb-a17c-7c163d721ff5",
  "start_point": {"latitude": 59.9398, "longitude": 30.3146},
  "end_point": {"latitude": 59.9290, "longitude": 30.3626},
  "price": 1450
}')
id=$(printf '%s' "$trip" | jq -er .id)
printf '%s\n' "$trip" | jq '{id, status, price}'

curl -fsS "$base/$id/positions" -H 'Content-Type: application/json' -d "{
  \"coordinates\": {\"latitude\": 59.9343, \"longitude\": 30.3351},
  \"recorded_at\": \"$(date -u +%FT%TZ)\"
}" | jq .

curl -fsS "$base/$id/positions" | jq .positions
curl -fsS -X POST "$base/$id/finish" | jq '{id, status, finished_at}'
```

В первом ответе статус будет `active`. В маршруте появится одна точка.
Последний ответ содержит статус `completed` и время завершения. По тому же
`$id` можно найти событие в Kafka. [Проверка публикации](../contracts/events/README.md#verify-event)

## Методы API

Для HTTP базовый адрес — `http://localhost:8080/api/v1`. Для gRPC используйте
`localhost:9091` и сервис `tripgo.trip.v1.TripService`. На локальном стенде включён
gRPC reflection, соединение открывается без TLS.

| Действие | HTTP | Успех | gRPC |
|---|---|---|---|
| Создать поездку | `POST /trips` | `201` или `200` при повторе | `CreateTrip` |
| Получить текущее состояние | `GET /trips/{id}` | `200` | `GetTrip` |
| Записать GPS-точку | `POST /trips/{id}/positions` | `201` | `AddPosition` |
| Прочитать маршрут | `GET /trips/{id}/positions` | `200` | `ListPositions` |
| Подписаться на новые точки | — | — | `WatchTripPositions` |
| Завершить поездку | `POST /trips/{id}/finish` | `200` | `FinishTrip` |

Для создания поездки и добавления точки по HTTP передавайте один JSON-объект
размером до 1 МиБ с `Content-Type: application/json`. Сервис отклоняет неизвестные
поля. Идентификаторы участников — ненулевые UUID. Цена — целое число рублей от нуля.
Широта лежит в диапазоне от −90 до 90°, долгота — от −180 до 180°.

## Создание и повтор запроса

Пример показывает, что произойдёт, если клиент не получил ответ и повторил запрос.
Для него нужны `curl`, `jq` и `uuidgen`. Команды ниже выполняются в одном терминале
при выключенной тестовой авторизации.

```sh
base="http://localhost:${HTTP_PORT:-8080}/api/v1/trips"
key=$(uuidgen)
body='{
  "user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c",
  "driver_id":"0fb02c1f-23dd-4203-8db5-00cebc4aba57",
  "start_point":{"latitude":59.9398,"longitude":30.3146},
  "end_point":{"latitude":59.9290,"longitude":30.3626},
  "price":1450
}'
create_trip() {
  curl -sS -H 'Content-Type: application/json' -H "Idempotency-Key: $key" \
    -d "$1" "$base" -w '\n%{http_code}\n'
}
first=$(create_trip "$body")
printf '%s\n' "$first"
create_trip "$body"
create_trip "$(printf '%s' "$body" | jq '.price = 1500')"
```

Первый вызов вернёт `201` и заголовок `Location`, второй — `200` с тем же `id`,
третий — `409 idempotency_conflict`. Ответ на повтор содержит снимок поездки
при создании. Запросите `GET /trips/{id}`, чтобы узнать актуальный статус.

Ключ действует 24 часа и поддерживается только для создания поездки по HTTP.
Без ключа ещё одна попытка создать поездку для занятого водителя вернёт
`409 driver_busy`. У Kafka-команды свой идентификатор `command_id`.

## Подписка на координаты

Для следующих команд дополнительно нужен `grpcurl`. В том же терминале
получите ID из первого ответа и запустите подписку в фоне.

```sh
id=$(printf '%s' "$first" | jq -er 'objects | .id')
grpcurl -plaintext -v -d "{\"tripId\":\"$id\"}" "localhost:${GRPC_PORT:-9091}" \
  tripgo.trip.v1.TripService/WatchTripPositions &
watch_pid=$!
```

Дождитесь `Response headers received`. Затем отправьте точку по HTTP.
В выводе gRPC появится сообщение `Position` с тем же идентификатором точки.

```sh
curl -fsS "$base/$id/positions" -H 'Content-Type: application/json' -d "{
  \"coordinates\": {\"latitude\": 59.9343, \"longitude\": 30.3351},
  \"recorded_at\": \"$(date -u +%FT%TZ)\"
}" | jq .

grpcurl -plaintext -d "{\"tripId\":\"$id\",\"limit\":10}" "localhost:${GRPC_PORT:-9091}" \
  tripgo.trip.v1.TripService/ListPositions
curl -fsS -X POST "$base/$id/finish" | jq .status
wait "$watch_pid"
```

После завершения поездки сервер досылает оставшиеся точки и закрывает поток.
Повторный `finish` вернёт `409 trip_completed`. Просматривать маршрут по-прежнему можно.

<a name="position-history"></a>

### История и поток

- `recorded_at` — время фиксации на устройстве в RFC 3339. Сервис допускает
  опережение серверных часов до минуты. Повторная отправка точки создаёт новую запись.
- HTTP возвращает весь маршрут в поле `positions` в порядке `(recorded_at, id)`.
  В gRPC `ListPositions` принимает нижнюю границу `from` включительно, верхнюю
  `to` исключительно и `limit`. Нулевой лимит снимает ограничение.
- `WatchTripPositions` выдаёт только новые точки в порядке их записи. При задержке
  на устройстве точка может прийти в поток последней и попасть в середину маршрута.
  При переподключении откройте поток, дождитесь заголовков, запросите историю
  и объедините результаты по `id` точки. Если поездка уже завершена, достаточно истории.
- Когда клиент не успевает читать и буфер переполняется, сервер закрывает
  его поток с `RESOURCE_EXHAUSTED`. Так медленный клиент не задерживает остальных.

## Ошибки

HTTP возвращает `application/problem+json`. Для обработки ошибки используйте поле
`code`. Поле `instance` указывает на путь запроса.

| HTTP | `code` | gRPC |
|---|---|---|
| 400 | `invalid_request` | `INVALID_ARGUMENT` |
| 401 | `unauthenticated` | `UNAUTHENTICATED` |
| 403 | `forbidden` | `PERMISSION_DENIED` |
| 404 | `trip_not_found` | `NOT_FOUND` |
| 409 | `driver_busy` | `ALREADY_EXISTS` |
| 409 | `trip_completed` | `FAILED_PRECONDITION` |
| 409 | `idempotency_conflict` | — |
| 500 | `internal_error` | `INTERNAL` |

<a name="mock-auth"></a>

## Тестовая авторизация

По умолчанию проверка выключена. При `AUTH_MOCK_ENABLED=true` передайте
`Authorization: Bearer <UUID>` в HTTP или `authorization: Bearer <UUID>`
в метаданных gRPC. [Как задать переменную](development.md#configuration)

| Кто вызывает | Разрешённые действия |
|---|---|
| Пассажир (`user_id`) | Создать поездку, читать её статус и маршрут, подписаться на точки |
| Водитель (`driver_id`) | Читать статус и маршрут, подписаться на точки, добавлять их и завершать поездку |

UUID можно подставить вручную, подпись не проверяется. Этот режим подходит
только для проверки прав доступа. Проверки состояния сервиса и команды Kafka
работают без токена.
