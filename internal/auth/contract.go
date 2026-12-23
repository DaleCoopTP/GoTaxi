//go:generate go tool mockgen -source contract.go -destination mocks_test.go -package auth_test

package auth

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/trip"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/model"
)

type authenticator interface {
	Authenticate(ctx context.Context, token string) (uuid.UUID, error)
}

type tripCreator interface {
	Create(ctx context.Context, input model.CreateTripInput) (trip.Trip, error)
	CreateWithKey(ctx context.Context, input model.CreateTripInput, key *uuid.UUID) (trip.Trip, bool, error)
}

type tripReader interface {
	Get(ctx context.Context, id uuid.UUID) (trip.Trip, error)
}

type tripFinisher interface {
	Finish(ctx context.Context, id uuid.UUID) (trip.Trip, error)
}

type positionWriter interface {
	Save(ctx context.Context, tripID uuid.UUID, point trip.Point, recordedAt time.Time) (trip.Position, error)
}

type positionReader interface {
	List(ctx context.Context, tripID uuid.UUID) ([]trip.Position, error)
	ListFiltered(ctx context.Context, tripID uuid.UUID, filter model.PositionFilter) ([]trip.Position, error)
}
