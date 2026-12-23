package auth_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/auth"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/trip"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/model"
)

type operation struct {
	name      string
	passenger error
	driver    error
	readsTrip bool
	call      func(context.Context, *auth.Service) error
	expect    func(usecaseMocks)
}

type usecaseMocks struct {
	creator   *MocktripCreator
	reader    *MocktripReader
	finisher  *MocktripFinisher
	positions *MockpositionWriter
	route     *MockpositionReader
}

func newService(t *testing.T, enabled bool) (*auth.Service, usecaseMocks) {
	t.Helper()
	ctrl := gomock.NewController(t)
	mocks := usecaseMocks{
		creator: NewMocktripCreator(ctrl), reader: NewMocktripReader(ctrl), finisher: NewMocktripFinisher(ctrl),
		positions: NewMockpositionWriter(ctrl), route: NewMockpositionReader(ctrl),
	}
	return auth.New(enabled, auth.MockAuthenticator{}, mocks.creator, mocks.reader, mocks.finisher, mocks.positions, mocks.route), mocks
}

func operations(value trip.Trip) []operation {
	input := model.CreateTripInput{UserID: value.UserID, DriverID: value.DriverID}
	key := uuid.New()
	point := trip.Point{Latitude: 59.9343, Longitude: 30.3351}
	recordedAt := time.Date(2026, time.May, 4, 10, 0, 0, 0, time.UTC)
	filter := model.PositionFilter{Limit: 5}
	return []operation{
		{
			name: "create", driver: auth.ErrForbidden,
			call: func(ctx context.Context, s *auth.Service) error {
				_, err := s.Create(ctx, input)
				return err
			},
			expect: func(m usecaseMocks) { m.creator.EXPECT().Create(gomock.Any(), input) },
		},
		{
			name: "create with key", driver: auth.ErrForbidden,
			call: func(ctx context.Context, s *auth.Service) error {
				_, _, err := s.CreateWithKey(ctx, input, &key)
				return err
			},
			expect: func(m usecaseMocks) { m.creator.EXPECT().CreateWithKey(gomock.Any(), input, &key) },
		},
		{
			name: "get", readsTrip: true,
			call: func(ctx context.Context, s *auth.Service) error {
				got, err := s.Get(ctx, value.ID)
				if err == nil && got.ID != value.ID {
					return errors.New("unexpected trip")
				}
				return err
			},
			expect: func(usecaseMocks) {},
		},
		{
			name: "finish", passenger: auth.ErrForbidden, readsTrip: true,
			call: func(ctx context.Context, s *auth.Service) error {
				_, err := s.Finish(ctx, value.ID)
				return err
			},
			expect: func(m usecaseMocks) { m.finisher.EXPECT().Finish(gomock.Any(), value.ID) },
		},
		{
			name: "save position", passenger: auth.ErrForbidden, readsTrip: true,
			call: func(ctx context.Context, s *auth.Service) error {
				_, err := s.Save(ctx, value.ID, point, recordedAt)
				return err
			},
			expect: func(m usecaseMocks) { m.positions.EXPECT().Save(gomock.Any(), value.ID, point, recordedAt) },
		},
		{
			name: "list positions", readsTrip: true,
			call: func(ctx context.Context, s *auth.Service) error {
				_, err := s.List(ctx, value.ID)
				return err
			},
			expect: func(m usecaseMocks) { m.route.EXPECT().List(gomock.Any(), value.ID) },
		},
		{
			name: "list filtered positions", readsTrip: true,
			call: func(ctx context.Context, s *auth.Service) error {
				_, err := s.ListFiltered(ctx, value.ID, filter)
				return err
			},
			expect: func(m usecaseMocks) { m.route.EXPECT().ListFiltered(gomock.Any(), value.ID, filter) },
		},
	}
}

func TestServiceAuthorizesCaller(t *testing.T) {
	value := trip.Trip{ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New()}
	for _, op := range operations(value) {
		for _, caller := range []struct {
			name, header string
			want         error
		}{
			{"passenger", "Bearer " + value.UserID.String(), op.passenger},
			{"driver", "bearer " + value.DriverID.String(), op.driver},
			{"stranger", "Bearer " + uuid.NewString(), auth.ErrForbidden},
			{"no token", "", auth.ErrUnauthenticated},
			{"other scheme", "Basic " + value.DriverID.String(), auth.ErrUnauthenticated},
			{"malformed token", "Bearer token", auth.ErrUnauthenticated},
			{"zero token", "Bearer " + uuid.Nil.String(), auth.ErrUnauthenticated},
		} {
			t.Run(op.name+"/"+caller.name, func(t *testing.T) {
				service, mocks := newService(t, true)
				if op.readsTrip && !errors.Is(caller.want, auth.ErrUnauthenticated) {
					mocks.reader.EXPECT().Get(gomock.Any(), value.ID).Return(value, nil)
				}
				if caller.want == nil {
					op.expect(mocks)
				}
				ctx := auth.WithAuthorization(t.Context(), []string{caller.header})
				if err := op.call(ctx, service); !errors.Is(err, caller.want) {
					t.Fatalf("got error %v, want %v", err, caller.want)
				}
			})
		}
	}
}

func TestServiceReturnsTripLookupError(t *testing.T) {
	value := trip.Trip{ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New()}
	for _, op := range operations(value) {
		if !op.readsTrip {
			continue
		}
		t.Run(op.name, func(t *testing.T) {
			service, mocks := newService(t, true)
			mocks.reader.EXPECT().Get(gomock.Any(), value.ID).Return(trip.Trip{}, trip.ErrNotFound)
			ctx := auth.WithAuthorization(t.Context(), []string{"Bearer " + value.DriverID.String()})
			if err := op.call(ctx, service); !errors.Is(err, trip.ErrNotFound) {
				t.Fatalf("got error %v, want %v", err, trip.ErrNotFound)
			}
		})
	}
}

func TestDisabledServicePassesThrough(t *testing.T) {
	value := trip.Trip{ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New()}
	for _, op := range operations(value) {
		t.Run(op.name, func(t *testing.T) {
			service, mocks := newService(t, false)
			if op.name == "get" {
				mocks.reader.EXPECT().Get(gomock.Any(), value.ID).Return(value, nil)
			}
			op.expect(mocks)
			if err := op.call(t.Context(), service); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRepeatedAuthorizationIsRejected(t *testing.T) {
	service, _ := newService(t, true)
	header := "Bearer " + uuid.NewString()
	ctx := auth.WithAuthorization(t.Context(), []string{header, header})
	if _, err := service.Get(ctx, uuid.New()); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Fatalf("got error %v, want %v", err, auth.ErrUnauthenticated)
	}
}
