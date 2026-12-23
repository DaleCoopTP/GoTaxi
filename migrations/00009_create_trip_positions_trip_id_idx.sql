-- +goose NO TRANSACTION

-- +goose Up
CREATE INDEX CONCURRENTLY IF NOT EXISTS trip_positions_trip_id_idx
    ON trip_positions (trip_id, id);

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS trip_positions_trip_id_idx;
