# Схема PostgreSQL

[Миграции Goose](../migrations/) задают структуру БД. Девять миграций создают
шесть прикладных таблиц и индексы. [Настройка тестовой базы](../docs/development.md#integration-tests)

```mermaid
erDiagram
    trips ||--o{ trip_positions : "точки маршрута"
    trips ||--|{ trip_status_history : "история статусов"
    trips ||--o| trip_idempotency_keys : "создание по HTTP"
    trips ||--o| processed_commands : "создание из Kafka"
    trips ||..o{ outbox_events : "события по aggregate_id"
```

Диаграмма показывает связи, которые создаёт сервис. У четырёх зависимых
таблиц есть внешний ключ `trip_id` с `ON DELETE CASCADE`. У outbox связь логическая
через `(aggregate_type, aggregate_id)`. Повторный запрос или команду сервис
распознаёт по ключу запроса или идентификатору команды.

## Поездка и её история

| Таблица | Что хранит | Правило |
|---|---|---|
| [trips](../migrations/00001_create_trips.sql) | UUID поездки, пассажира и водителя, точки отправления и назначения, цену, статус и время | При `active` поле `finished_at` пустое, при `completed` заполнено. Цена неотрицательна |
| [trip_status_history](../migrations/00002_create_trip_status_history.sql) | `from_status`, `to_status`, `reason`, `changed_at` | При создании `from_status` равен `NULL`. Сервис добавляет запись в транзакции изменения статуса |
| [trip_positions](../migrations/00004_add_trip_positions.sql) | ID точки, координаты, время на устройстве `recorded_at` и время приёма `created_at` | Для широты и долготы действуют ограничения `CHECK`. Та же миграция добавляет `trips.last_position_at` |

`trips_one_active_per_driver_idx` — уникальный индекс по `driver_id` с условием
`WHERE status = 'active'`. При одновременных запросах на одного водителя
PostgreSQL разрешит вставить одну активную поездку. После её завершения
водитель снова свободен. Ограничения на число активных поездок пассажира нет.

## Повторные запросы и доставка сообщений

| Таблица | Ключ | Содержание и срок хранения |
|---|---|---|
| [trip_idempotency_keys](../migrations/00003_create_trip_idempotency_keys.sql) | `key` (UUID) | SHA-256 входных данных, снимок поездки в JSONB и `expires_at`. Срок действия 24 часа, просроченную запись сервис удаляет при следующем обращении к ключу |
| [processed_commands](../migrations/00006_create_processed_commands.sql) | `command_id` (UUID) | Созданная поездка и время обработки команды. Автоматического удаления по сроку нет |
| [outbox_events](../migrations/00007_create_outbox_events.sql) | `id` (UUID события) | Тип, JSONB сообщения, время создания и публикации, число неудачных попыток, следующая попытка и последняя ошибка. Опубликованные события хранятся по умолчанию 7 дней |

## Индексы по сценариям чтения

| Запрос | Ключ индекса | Зачем нужен |
|---|---|---|
| [Маршрут](../migrations/00004_add_trip_positions.sql) | `(trip_id, recorded_at, id)` | Упорядочить точки по часам устройства, при совпадении времени — по ID |
| [Обновления gRPC](../migrations/00009_create_trip_positions_trip_id_idx.sql) | `(trip_id, id)` | Дочитать поступившие после курсора точки, в том числе с более ранним `recorded_at` |
| [Поездки без свежих координат](../migrations/00005_create_trips_active_last_seen_idx.sql) | `(COALESCE(last_position_at, started_at), id)` | Читать только активные поездки от самых давних, продолжать обход без `OFFSET` |
| [Публикация outbox](../migrations/00007_create_outbox_events.sql) | `(next_attempt_at, created_at)` и `(aggregate_type, aggregate_id, created_at, id)` | Выбирать готовые события и проверять, нет ли более раннего неопубликованного события той же поездки |
| [Очистка outbox](../migrations/00008_create_outbox_events_published_idx.sql) | `(published_at)` | Выбрать старые опубликованные записи, исключив ожидающие отправки |

<a name="database-diagnostics"></a>

## Диагностика

Откройте psql в локальном контейнере и выполните запросы ниже.

```sh
docker compose exec postgres psql -U tripgo -d tripgo
```

Для пяти последних поездок запрос показывает историю и состояние публикации.
До завершения поездки поля события будут пустыми.

```sql
WITH recent AS (
    SELECT id, status, started_at FROM trips ORDER BY started_at DESC LIMIT 5
)
SELECT t.id, t.status, h.from_status, h.to_status, h.changed_at,
       e.id AS event_id, e.published_at
FROM recent t
JOIN trip_status_history h ON h.trip_id = t.id
LEFT JOIN outbox_events e ON e.aggregate_type = 'trip' AND e.aggregate_id = t.id
                         AND h.to_status = 'completed'
ORDER BY t.started_at DESC, h.changed_at, h.id;
```

Если событие долго не появляется в Kafka, проверьте возраст записей,
число попыток и причину последней ошибки.

```sql
SELECT id, aggregate_id AS trip_id, now() - created_at AS age,
       attempts, next_attempt_at, last_error
FROM outbox_events
WHERE published_at IS NULL
ORDER BY created_at
LIMIT 20;
```
