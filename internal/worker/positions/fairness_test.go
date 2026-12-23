package positions_test

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/trip"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/worker/positions"
)

func silentTrips(n int, lastSeenAt time.Time) []trip.StaleTrip {
	trips := make([]trip.StaleTrip, n)
	for i := range trips {
		trips[i] = trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New(), LastSeenAt: lastSeenAt.Add(time.Duration(i) * time.Millisecond)}
	}
	return trips
}

func staleTable(ctrl *gomock.Controller, table []trip.StaleTrip) *MockstaleReader {
	slices.SortFunc(table, compareKey)
	reader := NewMockstaleReader(ctrl)
	reader.EXPECT().ListStale(gomock.Any(), staleAfter, gomock.Any(), batchSize).DoAndReturn(
		func(_ context.Context, staleAfter time.Duration, after *trip.StaleTrip, limit int) ([]trip.StaleTrip, error) {
			var batch []trip.StaleTrip
			for _, row := range table {
				if len(batch) == limit || !row.LastSeenAt.Before(time.Now().Add(-staleAfter)) {
					break
				}
				if after == nil || compareKey(row, *after) > 0 {
					batch = append(batch, row)
				}
			}
			return batch, nil
		}).AnyTimes()
	return reader
}

func TestAbandonedTripsDoNotStarveNewlySilentTrips(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const scansBeforeSilence, scansAfterSilence = 10, 5
		ctrl := gomock.NewController(t)
		begin := time.Now()
		abandoned := silentTrips(300, begin.Add(-24*time.Hour))
		newlySilent := silentTrips(20, begin.Add(scansBeforeSilence*checkInterval-staleAfter))
		var mu sync.Mutex
		askedAt := map[uuid.UUID][]time.Time{}
		push := NewMockpusher(ctrl)
		push.EXPECT().RequestPosition(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, _, id uuid.UUID) error {
				mu.Lock()
				askedAt[id] = append(askedAt[id], time.Now())
				mu.Unlock()
				time.Sleep(time.Second)
				return nil
			}).AnyTimes()
		m, _ := recordingMetrics(ctrl)
		svc := positions.New(config(4, 100), staleTable(ctrl, slices.Concat(abandoned, newlySilent)), push, m, slog.New(slog.DiscardHandler))
		svc.Start(context.Background())
		time.Sleep((scansBeforeSilence + scansAfterSilence) * checkInterval)
		if err := svc.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}

		missedAbandoned, missedNew := 0, 0
		for _, row := range abandoned {
			if len(askedAt[row.ID]) < 2 {
				missedAbandoned++
			}
		}
		for _, row := range newlySilent {
			if len(askedAt[row.ID]) == 0 {
				missedNew++
			}
		}
		if missedAbandoned > 0 || missedNew > 0 {
			t.Fatalf("%d of %d abandoned trips asked less than twice, %d of %d newly silent trips never asked",
				missedAbandoned, len(abandoned), missedNew, len(newlySilent))
		}
	})
}
