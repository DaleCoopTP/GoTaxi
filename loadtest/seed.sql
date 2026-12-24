BEGIN;

CREATE TEMP TABLE seed_trips ON COMMIT DROP AS
SELECT gen_random_uuid() AS id, now() - interval '1 day' - random() * interval '90 days' AS started_at
FROM generate_series(1, :trips);

INSERT INTO trips (id, user_id, driver_id, start_latitude, start_longitude, end_latitude, end_longitude,
                   price, status, started_at, finished_at, last_position_at)
SELECT id, gen_random_uuid(), gen_random_uuid(),
       59.85 + random() * 0.2, 30.15 + random() * 0.4, 59.85 + random() * 0.2, 30.15 + random() * 0.4,
       100 + (random() * 3000)::bigint, 'completed',
       started_at, started_at + interval '20 minutes', started_at + interval '19 minutes'
FROM seed_trips;

INSERT INTO trip_positions (trip_id, latitude, longitude, recorded_at)
SELECT id, 59.85 + random() * 0.2, 30.15 + random() * 0.4, started_at + step * interval '1 minute'
FROM seed_trips, generate_series(0, 19) AS step;

COMMIT;

VACUUM ANALYZE trips;
VACUUM ANALYZE trip_positions;
