package trip

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	tripdomain "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/trip"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/model"
)

const (
	lastPositionIDQuery = `SELECT COALESCE(max(id), 0) FROM trip_positions WHERE trip_id = $1`

	listUpdatesQuery = `SELECT watched.trip_id, trips.status, position.id, position.latitude, position.longitude, position.recorded_at
FROM unnest($1::uuid[], $2::bigint[]) AS watched (trip_id, after_id)
JOIN trips ON trips.id = watched.trip_id
LEFT JOIN LATERAL (
    SELECT id, latitude, longitude, recorded_at
    FROM trip_positions
    WHERE trip_id = watched.trip_id AND id > watched.after_id
    ORDER BY trip_id, id
    LIMIT $3
) AS position ON true
WHERE position.id IS NOT NULL OR trips.status = $4
ORDER BY watched.trip_id, position.id`
)

func (r *Repository) LastPositionID(ctx context.Context, tripID uuid.UUID) (int64, error) {
	queryCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	var id int64
	if err := r.tx.Executor(queryCtx).QueryRow(queryCtx, lastPositionIDQuery, tripID).Scan(&id); err != nil {
		return 0, fmt.Errorf("get last position (SQL %q): %w", lastPositionIDQuery, err)
	}
	return id, nil
}

func (r *Repository) ListUpdates(ctx context.Context, cursors []model.PositionCursor, limit int) ([]model.TripUpdates, error) {
	tripIDs, afterIDs := make([]uuid.UUID, len(cursors)), make([]int64, len(cursors))
	for i, cursor := range cursors {
		tripIDs[i], afterIDs[i] = cursor.TripID, cursor.AfterID
	}
	queryCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	rows, err := r.tx.Executor(queryCtx).Query(queryCtx, listUpdatesQuery, tripIDs, afterIDs, limit, tripdomain.StatusCompleted)
	if err != nil {
		return nil, fmt.Errorf("list trip updates (SQL %q): %w", listUpdatesQuery, err)
	}
	defer rows.Close()
	var updates []model.TripUpdates
	for rows.Next() {
		var tripID uuid.UUID
		var status string
		var id pgtype.Int8
		var latitude, longitude pgtype.Float8
		var recordedAt pgtype.Timestamptz
		if err := rows.Scan(&tripID, &status, &id, &latitude, &longitude, &recordedAt); err != nil {
			return nil, fmt.Errorf("scan trip update (SQL %q): %w", listUpdatesQuery, err)
		}
		if len(updates) == 0 || updates[len(updates)-1].TripID != tripID {
			updates = append(updates, model.TripUpdates{TripID: tripID, Completed: status == tripdomain.StatusCompleted})
		}
		if id.Valid {
			current := &updates[len(updates)-1]
			current.Positions = append(current.Positions, tripdomain.Position{
				ID: id.Int64, TripID: tripID,
				Point:      tripdomain.Point{Latitude: latitude.Float64, Longitude: longitude.Float64},
				RecordedAt: recordedAt.Time,
			})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list trip updates (SQL %q): %w", listUpdatesQuery, err)
	}
	return updates, nil
}
