package domain

import (
	"fmt"
	"sort"
	"strings"
)

const FuturesOrderCheckpointLimit = 1024

// MergeFuturesOrderCheckpoints preserves monotonic lifecycle facts while
// treating later occurrences as more recent for bounded retention.
func MergeFuturesOrderCheckpoints(older, newer []FuturesOrderCheckpoint) ([]FuturesOrderCheckpoint, error) {
	type retained struct {
		checkpoint FuturesOrderCheckpoint
		recency    int
	}
	byOrder := make(map[string]retained, len(older)+len(newer))
	recency := 0
	for _, source := range [][]FuturesOrderCheckpoint{older, newer} {
		for _, checkpoint := range source {
			orderID := strings.TrimSpace(checkpoint.OrderID)
			if orderID == "" || orderID != checkpoint.OrderID {
				return nil, fmt.Errorf("invalid Futures order checkpoint identity")
			}
			quantity, err := ParseSpotDecimal(checkpoint.ExecutedQtyDecimal)
			if err != nil {
				return nil, fmt.Errorf("Futures order checkpoint %s executed quantity: %w", orderID, err)
			}
			merged := checkpoint
			if previous, ok := byOrder[orderID]; ok {
				previousQuantity, err := ParseSpotDecimal(previous.checkpoint.ExecutedQtyDecimal)
				if err != nil {
					return nil, fmt.Errorf("Futures order checkpoint %s stored quantity: %w", orderID, err)
				}
				if quantity.Cmp(previousQuantity) < 0 {
					merged.ExecutedQtyDecimal = previous.checkpoint.ExecutedQtyDecimal
				}
				merged.Terminal = merged.Terminal || previous.checkpoint.Terminal
			}
			byOrder[orderID] = retained{checkpoint: merged, recency: recency}
			recency++
		}
	}
	ordered := make([]retained, 0, len(byOrder))
	for _, item := range byOrder {
		ordered = append(ordered, item)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].recency < ordered[j].recency })
	if len(ordered) > FuturesOrderCheckpointLimit {
		ordered = ordered[len(ordered)-FuturesOrderCheckpointLimit:]
	}
	out := make([]FuturesOrderCheckpoint, 0, len(ordered))
	for _, item := range ordered {
		out = append(out, item.checkpoint)
	}
	return out, nil
}
