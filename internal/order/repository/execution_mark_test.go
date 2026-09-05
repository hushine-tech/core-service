package repository

import (
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/order/lifecycle"
)

func TestFirstValidExecutionMarkWinsDuplicateReplay(t *testing.T) {
	observed := time.UnixMilli(1700000000000).UTC()
	first := &lifecycle.ExecutionMark{PriceDecimal: "100", ObservedAt: observed, ReceivedAt: observed.Add(time.Millisecond), Source: "binance_mark_price_stream_1s"}
	second := &lifecycle.ExecutionMark{PriceDecimal: "101", ObservedAt: observed.Add(time.Second), ReceivedAt: observed.Add(time.Second + time.Millisecond), Source: "binance_mark_price_stream_1s"}

	if got := firstValidExecutionMark(nil, first); got == nil || got.PriceDecimal != "100" {
		t.Fatalf("nil then valid = %+v, want first valid mark", got)
	}
	if got := firstValidExecutionMark(first, second); got == nil || got.PriceDecimal != "100" {
		t.Fatalf("valid then distinct valid = %+v, want immutable first mark", got)
	}
	invalid := &lifecycle.ExecutionMark{PriceDecimal: "0", ObservedAt: observed, ReceivedAt: observed, Source: "binance_mark_price_stream_1s"}
	if got := firstValidExecutionMark(invalid, second); got == nil || got.PriceDecimal != "101" {
		t.Fatalf("invalid then valid = %+v, want later first valid mark", got)
	}
}
