# Go Taxi

**Бэкенд сервиса для заказа такси**

Trip Service управляет поездкой с момента назначения водителя. Он принимает
GPS-координаты автомобиля, передаёт их в приложение пассажира и сохраняет
маршрут. Микросервис написан на Go, хранит данные в PostgreSQL и обменивается
командами и событиями через Kafka.

## Содержание

- [Возможности](#features)
- [Архитектура](#architecture)
- [Производительность](#benchmark)
- [Getting Started](#getting-started)
- [Надёжность и мониторинг](#observability)
- [Структура проекта](#project-structure)
- [Тестирование](#testing)

<a name="features"></a>

## Возможности

- **Поездки.** HTTP и gRPC поддерживают создание, чтение и завершение поездок.
  Частичный уникальный индекс PostgreSQL гарантирует одну активную поездку
  на водителя даже при конкурентных запросах.
- **Идемпотентность.** Повторный HTTP-запрос на создание с тем же
  `Idempotency-Key` и теми же данными в течение 24 часов возвращает сохранённый
  снимок поездки. Для команд Kafka ключом служит `command_id`.
- **GPS.** Пассажир получает новые точки через `WatchTripPositions` по gRPC.
  При запросе истории точки сортируются по времени записи на устройстве.
- **Доставка событий.** Trip Service обновляет статус поездки и сохраняет
  `trip.completed` в одной транзакции (Transactional Outbox). При сбое
  публикации воркер повторяет отправку. Потребитель может отсечь дубликаты по `event_id`.

<a name="architecture"></a>

## Архитектура

```mermaid
flowchart LR
    Client["Клиент"] -->|HTTP / gRPC| Trip["Trip Service · Go"]
    Trip -->|WatchTripPositions| Client
    Commands["Kafka · trip.commands.v1"] --> Trip
    Trip -->|Поездки, точки, outbox| DB[("PostgreSQL")]
    DB -->|Новые точки| Trip
    DB -->|События к отправке| Worker["Воркер outbox"]
    Worker --> Events["Kafka · trip.events.v1"]
    Trip -->|Запрос координат по gRPC| Push["Push Service"]
```

- **Trip Service** обрабатывает запросы HTTP и gRPC и читает команды из `trip.commands.v1`.
- **PostgreSQL** хранит состояние, маршрут и outbox. Экземпляры Trip Service
  читают новые точки из общей базы, поэтому запрос на запись и подписка могут
  обслуживаться разными экземплярами.
- **Воркер outbox** работает в процессе Trip Service и публикует сохранённые события
  в `trip.events.v1`.
- **Push Service** получает gRPC-запрос на обновление координат, если водитель
  давно их не передавал. Локальный стенд использует заглушку.

[Описание архитектуры](docs/architecture.md) · [Схема PostgreSQL](contracts/schema.md) · [Контракты Kafka](contracts/events/README.md)

<a name="benchmark"></a>

## Производительность

HTTP API тестировали в k6 с 1 000 активных поездок. Около 80% запросов приходилось
на запись GPS-точек. Trip Service, PostgreSQL, Redpanda и k6 работали на одной
виртуальной машине с 4 vCPU. Экспорт телеметрии был выключен.

Каждый из трёх прогонов длился 60 секунд при нагрузке **1 000 RPS**.

| Метрика | По трём прогонам |
|---|---:|
| Запросы | 180 000 |
| Ответы с неожиданным HTTP-статусом | 0 |
| p95 времени ответа | 2,5–2,7 мс |
| p99 времени ответа | 4,7–5,9 мс |

[Сценарий k6](loadtest/README.md#run-benchmark) · [Результаты по прогонам](loadtest/README.md#benchmark-results)

## Getting Started

Для локального запуска нужен Docker Compose v2. Compose поднимет зависимости,
применит миграции PostgreSQL и создаст топики в Redpanda.

```sh
git clone https://github.com/DaleCoopTP/GoTaxi-HighLoad.git
cd GoTaxi-HighLoad
docker compose up -d --build --wait
curl -i http://localhost:8080/ready
```

HTTP доступен на `localhost:8080`, gRPC на `localhost:9091`. При доступной
PostgreSQL запрос `GET /ready` вернёт `200 OK`.

[Пример поездки в четырёх HTTP-запросах](docs/api.md#trip-example) · [Проверка события в Kafka](contracts/events/README.md#verify-event)

### Контракты API

`oapi-codegen` генерирует модели и маршрутизатор chi по HTTP-контракту.
Методы gRPC и типы сообщений определены в Protobuf.

[OpenAPI 3.0](contracts/openapi/trip-service.openapi.yaml) · [trip_service.proto](contracts/proto/trip/v1/trip_service.proto)

<a name="observability"></a>

## Надёжность и мониторинг

- **API и БД.** Метрики показывают частоту запросов, задержки и коды ответа.
  `/health` проверяет доступность HTTP-сервера, `/ready` проверяет связь с PostgreSQL.
- **Kafka.** По размеру очереди outbox и возрасту старейшего события видно,
  успевает ли воркер публиковать события. Для входящих команд измеряется
  отставание потребителя. Некорректные команды попадают в DLQ.
- **Push Service.** Таймауты, лимит запросов и Circuit Breaker ограничивают
  нагрузку на сервис уведомлений. Отдельно измеряются размер очереди
  запросов и число занятых воркеров.

Метрики и трассировки собирает OpenTelemetry. Поля `trace_id` и `span_id`
в JSON-логах связывают записи с трассировками. При остановке сервису по
умолчанию отводится 10 секунд на завершение запросов и фоновых задач.

### Проверка отказа брокера

Снимок Grafana с локального прогона k6, во время которого на 20 секунд
приостановили Redpanda.

![Графики HTTP-запросов, задержек, публикации событий и очереди outbox в Grafana](docs/monitoring/grafana.png)

[Запуск Grafana](docs/monitoring/README.md#run-grafana) · [Разбор эксперимента](docs/monitoring/README.md#broker-outage) · [Дашборд в JSON](docs/monitoring/trip-service.json)

<a name="project-structure"></a>

## Структура проекта

```text
cmd/
  trip-service/    запуск API и фоновых задач
  push-stub/       заглушка сервиса уведомлений
contracts/         OpenAPI, Protobuf и форматы сообщений Kafka
internal/
  domain/          доменные модели поездки и координат
  usecase/         юзкейсы управления поездками и работы с координатами
  http/            обработчики HTTP
  grpc/            gRPC-сервер
  repository/      запросы к PostgreSQL
  consumer/        обработка команд Kafka
  worker/          outbox, подписки и опрос водителей
  infra/           клиенты PostgreSQL и Kafka, OpenTelemetry
migrations/        миграции PostgreSQL
loadtest/          сценарии k6
docs/monitoring/   конфигурация стенда и дашборд Grafana
```

<a name="testing"></a>

## Тестирование

Для модульных тестов с детектором гонок нужны Go 1.25.7 или новее,
Make и компилятор C.

```sh
make test
```

Интеграционные тесты проверяют конкурентные запросы, откат транзакций
и повторную доставку сообщений. Для запуска нужны отдельная база PostgreSQL
и Docker для Testcontainers. [Запуск интеграционных тестов](docs/development.md#integration-tests)
