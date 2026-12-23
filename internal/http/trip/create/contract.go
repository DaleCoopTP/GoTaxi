//go:generate go tool mockgen -source contract.go -destination mocks_test.go -package create_test

package create

import (
	"context"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/trip"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/model"
)

type usecase interface {
	CreateWithKey(ctx context.Context, input model.CreateTripInput, key *uuid.UUID) (trip.Trip, bool, error)
}
