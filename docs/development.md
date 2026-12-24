# Локальная разработка и диагностика

[Getting Started](../README.md#getting-started) · [Конфигурация](../.env.example) · [Makefile](../Makefile) · [CI](../.github/workflows/ci.yml)

<a name="integration-tests"></a>

## Интеграционные тесты

Понадобятся Go 1.25.7 или новее, Make, компилятор C и Docker Compose v2.
Выполняйте команды из корня репозитория. Выделите для тестов отдельную базу.
Тесты создают записи, временные триггеры и моделируют сбои.
Для Kafka [Testcontainers](../internal/integration/kafka_commands_integration_test.go)
запускает собственную Redpanda. Первый запуск может потребовать загрузки образов.

```sh
docker compose up -d --wait postgres
docker compose exec -T postgres createdb -U tripgo tripgo_test
export TEST_DATABASE_URL="postgres://tripgo:tripgo@localhost:${POSTGRES_PORT:-5432}/tripgo_test?sslmode=disable"
go tool goose -dir migrations postgres "$TEST_DATABASE_URL" up
make test-integration
```

`createdb` выполняется один раз для нового тома. При следующих запусках
пропустите эту строку. `TEST_DATABASE_URL` нужно экспортировать в каждом новом
терминале. Если порт базы менялся, проверьте значение `POSTGRES_PORT`.

Для точечной проверки, например доставки координат между экземплярами,
используйте фильтр Go.

```sh
make test-integration TEST_FLAGS='-count=1 -run TestWatchReceivesUpdatesSavedByAnotherInstance'
```

<a name="configuration"></a>

## Порты и конфигурация

[Compose](../docker-compose.yml) публикует порты только на `127.0.0.1`.

| Сервис | Порт на хосте | Переменная Compose |
|---|---|---|
| HTTP | 8080 | `HTTP_PORT` |
| gRPC | 9091 | `GRPC_PORT` |
| PostgreSQL | 5432 | `POSTGRES_PORT` |
| Redpanda, Kafka API | 19092 | `REDPANDA_PORT` |
| Push Service, gRPC | 9095 | `PUSH_PORT` |

Если на машине уже работают HTTP-сервер и PostgreSQL, измените внешние порты
перед запуском. Выполняйте остальные примеры в том же терминале.

```sh
export HTTP_PORT=18080 POSTGRES_PORT=15432
docker compose up -d --build --wait
curl -fsS --retry 10 --retry-connrefused --retry-delay 1 "http://localhost:$HTTP_PORT/ready"
```

Контейнер `trip-service` получает переменные из [`.env.example`](../.env.example).
Compose переопределяет `DATABASE_URL`, `BROKER_BROKERS` и `PUSH_GRPC_ADDR`
внутренними адресами сервисов. Файл `.env` служит источником подстановок
для Compose. Произвольные параметры из него в контейнер автоматически не попадают.

Например, для проверки [тестовой авторизации](api.md#mock-auth)
можно добавить в локальный `compose.override.yaml` следующий фрагмент
и выполнить `docker compose up -d trip-service`.

```yaml
services:
  trip-service:
    environment:
      AUTH_MOCK_ENABLED: "true"
```

Чтобы вернуться к примерам без токена и тесту k6, уберите это переопределение
и повторите команду. Локальный файл переопределений не входит в `.gitignore`.

## Запуск Go на хосте

Этот вариант удобен для отладки. Понадобятся Go версии из [go.mod](../go.mod)
или новее, Make и Docker Compose. Из корня репозитория запустите инфраструктуру
со стандартными портами. Если полный стенд уже работает, сначала остановите
его командой `docker compose down`, чтобы освободить порты API.

```sh
docker compose up -d --build --wait postgres redpanda push-stub
docker compose run --rm migrate
docker compose run --rm topics
test -f .env || cp .env.example .env
make run
```

`make run` загружает `.env.example`, затем локальный `.env`. Значения в `.env`
должны подходить для shell. При нестандартных портах измените соответствующие
адреса в этом файле, например `DATABASE_URL=postgres://tripgo:tripgo@localhost:15432/tripgo?sslmode=disable`
и `HTTP_ADDR=:18080`. Сам бинарный файл читает переменные окружения.
При недоступности PostgreSQL [стартовая проверка](../internal/infra/postgres/pool.go)
завершит запуск с ошибкой.

## Проверки и генерация

| Команда | Что выполняет |
|---|---|
| `make test` | Модульные тесты с `-race` и общим покрытием. Для детектора гонок нужны cgo и компилятор C |
| `make test-integration` | Тесты с тегом `integration` и детектором гонок. Подготовка БД описана в начале документа |
| `make lint` | Проверка через `golangci-lint`. В CI указана версия `v2.14.0` |
| `make generate` | Генерация HTTP-моделей, роутера, моков и gRPC-кода. Понадобится `protoc`, Go-инструменты закреплены в `go.mod` |
| `make migrate` | Применение миграций по `DATABASE_URL` из `.env` |
| `make migrate-down` | Откат одной миграции по тому же адресу. Перед вызовом проверьте целевую БД, откат может удалить данные |

После правки [OpenAPI](../contracts/openapi/trip-service.openapi.yaml) или
[Protobuf](../contracts/proto/) запустите `make generate` и проверьте
`git diff -- internal/generated`. Сгенерированные файлы хранятся в репозитории.
[HTTP-контракт Push Service](../contracts/openapi/push-service.openapi.yaml)
и [проект WebSocket API](../contracts/asyncapi/driver-updates.asyncapi.yaml)
не используются работающим стендом.

## Диагностика

```sh
docker compose ps -a
docker compose logs --tail=50 migrate topics trip-service
docker compose exec -T redpanda rpk topic list -X brokers=redpanda:9092
```

- `migrate` и `topics` выполняются один раз. Состояние `Exited (0)` означает успех.
- `GET /health` проверяет, что HTTP-сервер отвечает. `GET /ready` проверяет
  подключение к PostgreSQL и вернёт `503`, если БД недоступна. Состояние Kafka
  и Push Service в эту проверку не входит.
- Если статус поездки изменился, а событие не пришло, проверьте
  [неопубликованные записи](../contracts/schema.md#database-diagnostics) и логи воркера.
- Чтобы увидеть запрос координат, оставьте активную поездку без точек более
  минуты и дождитесь очередного обхода. В `docker compose logs push-stub`
  появится запись `push accepted`. Заглушка не отправляет уведомление на устройство.

### Логи и метрики

Сервис пишет JSON-логи через `slog`. Поля `trace_id` и `span_id` связывают
записи с трассировкой. [Экспорт OpenTelemetry](../internal/infra/telemetry/sdk.go)
по умолчанию выключен. Для включения укажите доступный из процесса адрес
коллектора в `OTEL_EXPORTER_OTLP_ENDPOINT` и протокол `http/protobuf` или `grpc`
в `OTEL_EXPORTER_OTLP_PROTOCOL`. Для локальной проверки используйте
[стенд с Grafana, Prometheus и Tempo](monitoring/README.md#run-grafana).

| Вопрос | Метрики |
|---|---|
| Где растёт задержка запроса? | `http.server.request.duration`, `rpc.server.duration`, `db.client.operation.duration` |
| Успевает ли воркер публиковать события? | `tripgo.outbox.pending`, `tripgo.outbox.age`, `tripgo.outbox.published` |
| Отстаёт ли потребитель команд? | `tripgo.consumer.lag`, `tripgo.commands.consumed` с результатами `ok`, `duplicate`, `dlq` |
| Перегружен ли опрос водителей? | `tripgo.position_requests.queue.size`, `tripgo.position_requests.workers.active`, `tripgo.push.circuit_breaker.state` |
