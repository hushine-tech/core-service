package service

import (
	"testing"

	portfoliov1 "github.com/hushine-tech/core-service/gen/portfoliov1"
)

func TestStrategyIndicatorProtoContract(t *testing.T) {
	req := &portfoliov1.SaveStrategyIndicatorsRequest{
		SessionId: "sess-1",
		UserId:    6,
		Definitions: []*portfoliov1.StrategyIndicatorDefinition{{
			SessionId:    "sess-1",
			StrategyId:   9,
			StreamKey:    "binance:perpetual_futures:ETHUSDT:1m",
			IndicatorKey: "alpha_score",
			Name:         "Alpha Score",
			Type:         "line",
			Pane:         "strategy",
			Color:        "#2563eb",
			Unit:         "score",
			Description:  "Internal alpha score",
		}},
		Chunks: []*portfoliov1.StrategyIndicatorChunk{{
			SessionId:    "sess-1",
			StreamKey:    "binance:perpetual_futures:ETHUSDT:1m",
			IndicatorKey: "alpha_score",
			ChunkIndex:   0,
			StartTimeMs:  1780000000000,
			EndTimeMs:    1780000060000,
			IntervalMs:   60000,
			Count:        2,
			ValuesJson:   `{"values":[0.12,0.15],"times":null}`,
			Finalized:    true,
		}},
	}

	if req.GetDefinitions()[0].GetIndicatorKey() != "alpha_score" {
		t.Fatalf("indicator key mismatch")
	}
	if req.GetChunks()[0].GetCount() != 2 {
		t.Fatalf("chunk count mismatch")
	}
	if !req.GetChunks()[0].GetFinalized() {
		t.Fatalf("chunk finalized mismatch")
	}
}
