package model

import (
	"time"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/trip"
)

type PositionFilter struct {
	From  *time.Time
	To    *time.Time
	Limit int
}

type PositionCursor struct {
	TripID  uuid.UUID
	AfterID int64
}

type TripUpdates struct {
	TripID    uuid.UUID
	Completed bool
	Positions []trip.Position
}
