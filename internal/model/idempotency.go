package model

import (
	"time"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/trip"
)

type IdempotencyRecord struct {
	RequestHash []byte
	Trip        trip.Trip
	ExpiresAt   time.Time
}
