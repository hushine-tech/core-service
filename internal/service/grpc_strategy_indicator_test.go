package service

import (
	"context"
	"testing"
	"time"

	portfoliov1 "github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/domain"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSaveAndListStrategyIndicatorsThroughGRPC(t *testing.T) {
	repo := newSessionStubRepo()
	repo.sessions["sess-indicators-grpc"] = domain.StrategySession{
		SessionID:   "sess-indicators-grpc",
		PortfolioID: 42,
		UserID:      strategyTestUserID,
		StrategyID:  9,
		Status:      "running",
		StartedAt:   time.Now().UTC(),
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	streamKey := "binance:perpetual_futures:ETHUSDT:1m"

	save, err := svc.SaveStrategyIndicators(context.Background(), &portfoliov1.SaveStrategyIndicatorsRequest{
		SessionId: "sess-indicators-grpc",
		UserId:    strategyTestUserID,
		Definitions: []*portfoliov1.StrategyIndicatorDefinition{{
			StrategyId:   9,
			StreamKey:    streamKey,
			IndicatorKey: "alpha_score",
			Name:         "Alpha Score",
			Type:         "line",
			Pane:         "strategy",
		}},
		Chunks: []*portfoliov1.StrategyIndicatorChunk{{
			StreamKey:    streamKey,
			IndicatorKey: "alpha_score",
			ChunkIndex:   0,
			StartTimeMs:  1000,
			EndTimeMs:    2000,
			IntervalMs:   1000,
			Count:        2,
			ValuesJson:   `{"values":[0.12,0.15],"times":null}`,
			Finalized:    true,
		}},
	})
	if err != nil {
		t.Fatalf("SaveStrategyIndicators: %v", err)
	}
	if save.GetDefinitionsSaved() != 1 || save.GetChunksSaved() != 1 {
		t.Fatalf("saved defs/chunks = %d/%d, want 1/1", save.GetDefinitionsSaved(), save.GetChunksSaved())
	}

	defs, err := svc.ListStrategyIndicators(context.Background(), &portfoliov1.ListStrategyIndicatorsRequest{
		SessionId: "sess-indicators-grpc",
		StreamKey: streamKey,
		UserId:    strategyTestUserID,
	})
	if err != nil {
		t.Fatalf("ListStrategyIndicators: %v", err)
	}
	if len(defs.GetDefinitions()) != 1 || defs.GetDefinitions()[0].GetIndicatorKey() != "alpha_score" {
		t.Fatalf("definitions = %+v", defs.GetDefinitions())
	}

	chunks, err := svc.ListStrategyIndicatorChunks(context.Background(), &portfoliov1.ListStrategyIndicatorChunksRequest{
		SessionId:     "sess-indicators-grpc",
		StreamKey:     streamKey,
		IndicatorKeys: []string{"alpha_score"},
		StartTimeMs:   1500,
		EndTimeMs:     2500,
		UserId:        strategyTestUserID,
	})
	if err != nil {
		t.Fatalf("ListStrategyIndicatorChunks: %v", err)
	}
	if len(chunks.GetChunks()) != 1 || chunks.GetChunks()[0].GetValuesJson() == "" {
		t.Fatalf("chunks = %+v", chunks.GetChunks())
	}
	if !chunks.GetChunks()[0].GetFinalized() {
		t.Fatalf("chunk finalized = false, want true")
	}
}

func TestSaveStrategyIndicatorsRejectsForeignSession(t *testing.T) {
	repo := newSessionStubRepo()
	repo.sessions["sess-indicators-foreign"] = domain.StrategySession{
		SessionID:   "sess-indicators-foreign",
		PortfolioID: 42,
		UserID:      strategyTestUserID,
		StrategyID:  9,
		Status:      "running",
		StartedAt:   time.Now().UTC(),
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.SaveStrategyIndicators(context.Background(), &portfoliov1.SaveStrategyIndicatorsRequest{
		SessionId: "sess-indicators-foreign",
		UserId:    strategyTestUserID + 1,
		Definitions: []*portfoliov1.StrategyIndicatorDefinition{{
			StreamKey:    "binance:perpetual_futures:ETHUSDT:1m",
			IndicatorKey: "alpha_score",
			Name:         "Alpha Score",
			Type:         "line",
			Pane:         "strategy",
		}},
	})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("SaveStrategyIndicators status = %v, want NotFound", status.Code(err))
	}
}

func TestSaveStrategyIndicatorsRejectsInvalidChunkJSON(t *testing.T) {
	repo := newSessionStubRepo()
	repo.sessions["sess-indicators-invalid"] = domain.StrategySession{
		SessionID:   "sess-indicators-invalid",
		PortfolioID: 42,
		UserID:      strategyTestUserID,
		StrategyID:  9,
		Status:      "running",
		StartedAt:   time.Now().UTC(),
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.SaveStrategyIndicators(context.Background(), &portfoliov1.SaveStrategyIndicatorsRequest{
		SessionId: "sess-indicators-invalid",
		UserId:    strategyTestUserID,
		Chunks: []*portfoliov1.StrategyIndicatorChunk{{
			StreamKey:    "binance:perpetual_futures:ETHUSDT:1m",
			IndicatorKey: "alpha_score",
			ChunkIndex:   0,
			StartTimeMs:  1000,
			EndTimeMs:    2000,
			IntervalMs:   1000,
			Count:        2,
			ValuesJson:   `{"values":[0.12,`,
		}},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("SaveStrategyIndicators status = %v, want InvalidArgument", status.Code(err))
	}
}
