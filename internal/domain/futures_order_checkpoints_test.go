package domain

import (
	"fmt"
	"testing"
)

func TestMergeFuturesOrderCheckpointsIsMonotonicAndBounded(t *testing.T) {
	older := []FuturesOrderCheckpoint{
		{OrderID: "older-only", ExecutedQtyDecimal: "0.1", Terminal: true},
		{OrderID: "overlap", ExecutedQtyDecimal: "0.2", Terminal: false},
	}
	newer := []FuturesOrderCheckpoint{
		{OrderID: "newer-only", ExecutedQtyDecimal: "0.3", Terminal: false},
		{OrderID: "overlap", ExecutedQtyDecimal: "0.500000000000000001", Terminal: true},
	}

	merged, err := MergeFuturesOrderCheckpoints(older, newer)
	if err != nil {
		t.Fatal(err)
	}
	want := []FuturesOrderCheckpoint{
		{OrderID: "older-only", ExecutedQtyDecimal: "0.1", Terminal: true},
		{OrderID: "newer-only", ExecutedQtyDecimal: "0.3", Terminal: false},
		{OrderID: "overlap", ExecutedQtyDecimal: "0.500000000000000001", Terminal: true},
	}
	if fmt.Sprint(merged) != fmt.Sprint(want) {
		t.Fatalf("merged checkpoints = %+v, want %+v", merged, want)
	}

	many := make([]FuturesOrderCheckpoint, 0, FuturesOrderCheckpointLimit+2)
	for index := 0; index < FuturesOrderCheckpointLimit+2; index++ {
		many = append(many, FuturesOrderCheckpoint{
			OrderID: fmt.Sprintf("order-%04d", index), ExecutedQtyDecimal: "0", Terminal: true,
		})
	}
	bounded, err := MergeFuturesOrderCheckpoints(nil, many)
	if err != nil {
		t.Fatal(err)
	}
	if len(bounded) != FuturesOrderCheckpointLimit || bounded[0].OrderID != "order-0002" || bounded[len(bounded)-1].OrderID != "order-1025" {
		t.Fatalf("bounded checkpoints len=%d first=%q last=%q", len(bounded), bounded[0].OrderID, bounded[len(bounded)-1].OrderID)
	}
}

func TestMergeFuturesOrderCheckpointsRejectsInvalidFacts(t *testing.T) {
	for _, checkpoint := range []FuturesOrderCheckpoint{
		{OrderID: "", ExecutedQtyDecimal: "0", Terminal: true},
		{OrderID: "bad-negative", ExecutedQtyDecimal: "-1", Terminal: true},
		{OrderID: "bad-exponent", ExecutedQtyDecimal: "1e-3", Terminal: false},
	} {
		if _, err := MergeFuturesOrderCheckpoints(nil, []FuturesOrderCheckpoint{checkpoint}); err == nil {
			t.Fatalf("invalid checkpoint was accepted: %+v", checkpoint)
		}
	}
}
