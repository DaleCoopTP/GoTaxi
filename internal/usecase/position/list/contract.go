//go:generate go tool mockgen -source contract.go -destination mocks_test.go -package list_test

package list

import (
	"context"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/trip"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/model"
)

type positionRepository interface {
	Get(ctx context.Context, id uuid.UUID) (trip.Trip, error)
	ListPositions(ctx context.Context, tripID uuid.UUID, filter model.PositionFilter) ([]trip.Position, error)
}
