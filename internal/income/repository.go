package income

import (
	"context"
	"time"

	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type Repository interface {
	FindSessionVenueAt(context.Context, int64, time.Time) (SessionVenue, error)
	FindBacktestSessionVenue(context.Context, int64, string, adapter.Route, time.Time) (SessionVenue, error)
	UpsertAndApply(context.Context, ApplyRequest) (Entry, ApplyOutcome, error)
	ListAfter(context.Context, string, int64, int) ([]Entry, error)
}
