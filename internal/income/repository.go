package income

import (
	"context"
	"time"
)

type Repository interface {
	FindSessionVenueAt(context.Context, int64, time.Time) (SessionVenue, error)
	UpsertAndApply(context.Context, ApplyRequest) (Entry, ApplyOutcome, error)
	ListAfter(context.Context, string, int64, int) ([]Entry, error)
}
