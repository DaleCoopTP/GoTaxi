package positionfeed

import (
	"context"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/trip"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/model"
)

type repository interface {
	ListUpdates(ctx context.Context, cursors []model.PositionCursor, limit int) ([]model.TripUpdates, error)
}

type subscribers interface {
	Cursors() []model.PositionCursor
	Publish(position trip.Position)
	Finish(tripID uuid.UUID)
}
