package position

import (
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/trip"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/generated"
)

func ToResponse(position trip.Position) api.TripPosition {
	return api.TripPosition{
		Id:          position.ID,
		TripId:      position.TripID,
		Coordinates: api.Coordinates{Latitude: position.Point.Latitude, Longitude: position.Point.Longitude},
		RecordedAt:  position.RecordedAt,
	}
}
