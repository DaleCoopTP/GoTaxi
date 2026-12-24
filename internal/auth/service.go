package auth

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/trip"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/model"
)

type Service struct {
	enabled       bool
	authenticator authenticator
	creator       tripCreator
	reader        tripReader
	finisher      tripFinisher
	positions     positionWriter
	route         positionReader
}

func New(enabled bool, authenticator authenticator, creator tripCreator, reader tripReader,
	finisher tripFinisher, positions positionWriter, route positionReader,
) *Service {
	return &Service{
		enabled: enabled, authenticator: authenticator, creator: creator, reader: reader,
		finisher: finisher, positions: positions, route: route,
	}
}

func (s *Service) Create(ctx context.Context, input model.CreateTripInput) (trip.Trip, error) {
	if err := s.authorizeCreate(ctx, input); err != nil {
		return trip.Trip{}, err
	}
	return s.creator.Create(ctx, input)
}

func (s *Service) CreateWithKey(ctx context.Context, input model.CreateTripInput, key *uuid.UUID) (trip.Trip, bool, error) {
	if err := s.authorizeCreate(ctx, input); err != nil {
		return trip.Trip{}, false, err
	}
	return s.creator.CreateWithKey(ctx, input, key)
}

func (s *Service) Get(ctx context.Context, id uuid.UUID) (trip.Trip, error) {
	if !s.enabled {
		return s.reader.Get(ctx, id)
	}
	caller, err := s.caller(ctx)
	if err != nil {
		return trip.Trip{}, err
	}
	value, err := s.reader.Get(ctx, id)
	if err != nil {
		return trip.Trip{}, err
	}
	if caller != value.UserID && caller != value.DriverID {
		return trip.Trip{}, ErrForbidden
	}
	return value, nil
}

func (s *Service) Finish(ctx context.Context, id uuid.UUID) (trip.Trip, error) {
	if err := s.authorizeDriver(ctx, id); err != nil {
		return trip.Trip{}, err
	}
	return s.finisher.Finish(ctx, id)
}

func (s *Service) Save(ctx context.Context, tripID uuid.UUID, point trip.Point, recordedAt time.Time) (trip.Position, error) {
	if err := s.authorizeDriver(ctx, tripID); err != nil {
		return trip.Position{}, err
	}
	return s.positions.Save(ctx, tripID, point, recordedAt)
}

func (s *Service) List(ctx context.Context, tripID uuid.UUID) ([]trip.Position, error) {
	if err := s.authorizeParticipant(ctx, tripID); err != nil {
		return nil, err
	}
	return s.route.List(ctx, tripID)
}

func (s *Service) ListFiltered(ctx context.Context, tripID uuid.UUID, filter model.PositionFilter) ([]trip.Position, error) {
	if err := s.authorizeParticipant(ctx, tripID); err != nil {
		return nil, err
	}
	return s.route.ListFiltered(ctx, tripID, filter)
}

func (s *Service) caller(ctx context.Context) (uuid.UUID, error) {
	token, ok := tokenFrom(ctx)
	if !ok {
		return uuid.Nil, ErrUnauthenticated
	}
	return s.authenticator.Authenticate(ctx, token)
}

func (s *Service) authorizeCreate(ctx context.Context, input model.CreateTripInput) error {
	if !s.enabled {
		return nil
	}
	caller, err := s.caller(ctx)
	if err != nil {
		return err
	}
	if caller != input.UserID {
		return ErrForbidden
	}
	return nil
}

func (s *Service) authorizeParticipant(ctx context.Context, tripID uuid.UUID) error {
	if !s.enabled {
		return nil
	}
	_, err := s.Get(ctx, tripID)
	return err
}

func (s *Service) authorizeDriver(ctx context.Context, tripID uuid.UUID) error {
	if !s.enabled {
		return nil
	}
	caller, err := s.caller(ctx)
	if err != nil {
		return err
	}
	value, err := s.reader.Get(ctx, tripID)
	if err != nil {
		return err
	}
	if caller != value.DriverID {
		return ErrForbidden
	}
	return nil
}
