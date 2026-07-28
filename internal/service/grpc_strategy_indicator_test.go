package service

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	portfoliov1 "github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/domain"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestSaveFinalizeAndListStrategyIndicatorsV2ThroughGRPC(t *testing.T) {
	repo := newSessionStubRepo()
	repo.sessions["sess-indicators-v2"] = domain.StrategySession{
		SessionID:   "sess-indicators-v2",
		PortfolioID: 42,
		UserID:      strategyTestUserID,
		StrategyID:  9,
		Status:      "running",
		StartedAt:   time.Now().UTC(),
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	streamKey := "binance:spot:BTCUSDT:1m"
	save, err := svc.SaveStrategyIndicatorsV2(
		context.Background(),
		&portfoliov1.SaveStrategyIndicatorsV2Request{
			SessionId: "sess-indicators-v2",
			UserId:    strategyTestUserID,
			Definitions: []*portfoliov1.StrategyIndicatorDefinitionV2{{
				StrategyId:      12345,
				StreamKey:       streamKey,
				IndicatorKey:    "alpha",
				Name:            "Alpha",
				Type:            "line",
				Pane:            "strategy",
				ConfigJson:      "{}",
				ProtocolVersion: 2,
			}},
			Chunks: []*portfoliov1.StrategyIndicatorChunkV2{{
				StreamKey:       streamKey,
				IndicatorKey:    "alpha",
				ChunkIndex:      0,
				StartSequence:   0,
				EndSequence:     1,
				StartTimeMs:     1_000,
				EndTimeMs:       9_000,
				IntervalMs:      60_000,
				Count:           2,
				TimesMs:         []int64{1_000, 9_000},
				ScalarValues:    []*portfoliov1.NullableDoubleV2{{Value: proto.Float64(0)}, {}},
				Revision:        2,
				ProtocolVersion: 2,
			}},
		},
	)
	if err != nil {
		t.Fatalf("SaveStrategyIndicatorsV2: %v", err)
	}
	if save.GetDefinitionsSaved() != 1 || save.GetChunksSaved() != 1 {
		t.Fatalf("save = %+v", save)
	}
	if repo.indicatorDefinitionsV2[0].StrategyID != 9 {
		t.Fatalf(
			"definition strategy_id = %d, want trusted session strategy 9",
			repo.indicatorDefinitionsV2[0].StrategyID,
		)
	}

	finalized, err := svc.FinalizeStrategyIndicatorChunksV2(
		context.Background(),
		&portfoliov1.FinalizeStrategyIndicatorChunksV2Request{
			SessionId: "sess-indicators-v2",
			UserId:    strategyTestUserID,
			Chunks: []*portfoliov1.StrategyIndicatorChunkFinalizationV2{{
				StreamKey:        streamKey,
				IndicatorKey:     "alpha",
				ChunkIndex:       0,
				ExpectedRevision: 2,
			}},
		},
	)
	if err != nil {
		t.Fatalf("FinalizeStrategyIndicatorChunksV2: %v", err)
	}
	if finalized.GetChunksFinalized() != 1 {
		t.Fatalf("finalized = %+v", finalized)
	}

	definitions, err := svc.ListStrategyIndicatorsV2(
		context.Background(),
		&portfoliov1.ListStrategyIndicatorsV2Request{
			SessionId: "sess-indicators-v2",
			StreamKey: streamKey,
			UserId:    strategyTestUserID,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(definitions.GetDefinitions()) != 1 ||
		definitions.GetDefinitions()[0].GetProtocolVersion() != 2 {
		t.Fatalf("definitions = %+v", definitions.GetDefinitions())
	}
	chunks, err := svc.ListStrategyIndicatorChunksV2(
		context.Background(),
		&portfoliov1.ListStrategyIndicatorChunksV2Request{
			SessionId:   "sess-indicators-v2",
			StreamKey:   streamKey,
			StartTimeMs: 1,
			EndTimeMs:   10_000,
			UserId:      strategyTestUserID,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(chunks.GetChunks()) != 1 ||
		!chunks.GetChunks()[0].GetFinalized() ||
		chunks.GetChunks()[0].GetScalarValues()[0].Value == nil ||
		chunks.GetChunks()[0].GetScalarValues()[1].Value != nil {
		t.Fatalf("chunks = %+v", chunks.GetChunks())
	}
}

func TestSaveStrategyIndicatorsV2RejectsInvalidChunks(t *testing.T) {
	base := &portfoliov1.StrategyIndicatorChunkV2{
		StreamKey:       "binance:spot:BTCUSDT:1m",
		IndicatorKey:    "alpha",
		ChunkIndex:      0,
		StartSequence:   0,
		EndSequence:     0,
		StartTimeMs:     1_000,
		EndTimeMs:       1_000,
		IntervalMs:      60_000,
		Count:           1,
		TimesMs:         []int64{1_000},
		ScalarValues:    []*portfoliov1.NullableDoubleV2{{Value: proto.Float64(1)}},
		Revision:        1,
		ProtocolVersion: 2,
	}
	tests := []struct {
		name           string
		definitionType string
		mutate         func(*portfoliov1.StrategyIndicatorChunkV2)
	}{
		{name: "protocol", mutate: func(chunk *portfoliov1.StrategyIndicatorChunkV2) {
			chunk.ProtocolVersion = 1
		}},
		{name: "count zero", mutate: func(chunk *portfoliov1.StrategyIndicatorChunkV2) {
			chunk.Count = 0
		}},
		{name: "time cardinality", mutate: func(chunk *portfoliov1.StrategyIndicatorChunkV2) {
			chunk.TimesMs = nil
		}},
		{name: "wrong start sequence", mutate: func(chunk *portfoliov1.StrategyIndicatorChunkV2) {
			chunk.StartSequence = 1
			chunk.EndSequence = 1
		}},
		{name: "chunk index exceeds database integer", mutate: func(chunk *portfoliov1.StrategyIndicatorChunkV2) {
			chunk.ChunkIndex = 1 << 31
			chunk.StartSequence = uint64(chunk.GetChunkIndex()) * 1024
			chunk.EndSequence = chunk.GetStartSequence()
		}},
		{name: "marker mismatch", definitionType: "marker", mutate: func(chunk *portfoliov1.StrategyIndicatorChunkV2) {
			chunk.ScalarValues = nil
			chunk.Markers = []*portfoliov1.StrategyIndicatorMarkerV2{{
				Sequence: 0,
				Offset:   0,
				TimeMs:   2_000,
			}}
		}},
		{name: "finalized save", mutate: func(chunk *portfoliov1.StrategyIndicatorChunkV2) {
			chunk.Finalized = true
		}},
		{name: "non-finite scalar", mutate: func(chunk *portfoliov1.StrategyIndicatorChunkV2) {
			chunk.ScalarValues[0].Value = proto.Float64(math.NaN())
		}},
		{name: "non-finite marker price", definitionType: "marker", mutate: func(chunk *portfoliov1.StrategyIndicatorChunkV2) {
			chunk.ScalarValues = nil
			chunk.Markers = []*portfoliov1.StrategyIndicatorMarkerV2{{
				Sequence: 0,
				Offset:   0,
				TimeMs:   1_000,
				Price:    proto.Float64(math.Inf(1)),
			}}
		}},
		{name: "scalar indicator with marker", mutate: func(chunk *portfoliov1.StrategyIndicatorChunkV2) {
			chunk.Markers = []*portfoliov1.StrategyIndicatorMarkerV2{{
				Sequence: 0,
				Offset:   0,
				TimeMs:   1_000,
				Text:     "unexpected",
			}}
		}},
		{name: "invalid marker position", definitionType: "marker", mutate: func(chunk *portfoliov1.StrategyIndicatorChunkV2) {
			chunk.ScalarValues = nil
			chunk.Markers = []*portfoliov1.StrategyIndicatorMarkerV2{{
				Sequence: 0,
				Offset:   0,
				TimeMs:   1_000,
				Position: "middle",
			}}
		}},
		{name: "invalid marker shape", definitionType: "marker", mutate: func(chunk *portfoliov1.StrategyIndicatorChunkV2) {
			chunk.ScalarValues = nil
			chunk.Markers = []*portfoliov1.StrategyIndicatorMarkerV2{{
				Sequence: 0,
				Offset:   0,
				TimeMs:   1_000,
				Shape:    "triangle",
			}}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			repo := newSessionStubRepo()
			repo.sessions["sess-invalid-v2"] = domain.StrategySession{
				SessionID:  "sess-invalid-v2",
				UserID:     strategyTestUserID,
				StrategyID: 9,
			}
			svc := NewPortfolioGRPCService(repo, nil, nil, nil)
			chunk := proto.Clone(base).(*portfoliov1.StrategyIndicatorChunkV2)
			test.mutate(chunk)
			definitionType := test.definitionType
			if definitionType == "" {
				definitionType = "line"
			}
			_, err := svc.SaveStrategyIndicatorsV2(
				context.Background(),
				&portfoliov1.SaveStrategyIndicatorsV2Request{
					SessionId: "sess-invalid-v2",
					UserId:    strategyTestUserID,
					Definitions: []*portfoliov1.StrategyIndicatorDefinitionV2{{
						StreamKey:       base.GetStreamKey(),
						IndicatorKey:    base.GetIndicatorKey(),
						Type:            definitionType,
						Pane:            "strategy",
						ConfigJson:      "{}",
						ProtocolVersion: 2,
					}},
					Chunks: []*portfoliov1.StrategyIndicatorChunkV2{chunk},
				},
			)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("status = %v, error=%v", status.Code(err), err)
			}
		})
	}
}

func TestSaveStrategyIndicatorsV2RejectsNonObjectConfigJSON(t *testing.T) {
	repo := newSessionStubRepo()
	repo.sessions["sess-invalid-config-v2"] = domain.StrategySession{
		SessionID:  "sess-invalid-config-v2",
		UserID:     strategyTestUserID,
		StrategyID: 9,
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.SaveStrategyIndicatorsV2(
		context.Background(),
		&portfoliov1.SaveStrategyIndicatorsV2Request{
			SessionId: "sess-invalid-config-v2",
			UserId:    strategyTestUserID,
			Definitions: []*portfoliov1.StrategyIndicatorDefinitionV2{{
				StreamKey:       "binance:spot:BTCUSDT:1m",
				IndicatorKey:    "alpha",
				Type:            "line",
				Pane:            "strategy",
				ConfigJson:      `[]`,
				ProtocolVersion: 2,
			}},
		},
	)

	if status.Code(err) != codes.InvalidArgument ||
		!strings.Contains(err.Error(), "config_json") {
		t.Fatalf("status = %v, error = %v", status.Code(err), err)
	}
}

func TestFinalizeStrategyIndicatorChunksV2RejectsRevisionAboveChunkLimit(t *testing.T) {
	repo := newSessionStubRepo()
	repo.sessions["sess-finalize-bound-v2"] = domain.StrategySession{
		SessionID:  "sess-finalize-bound-v2",
		UserID:     strategyTestUserID,
		StrategyID: 9,
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.FinalizeStrategyIndicatorChunksV2(
		context.Background(),
		&portfoliov1.FinalizeStrategyIndicatorChunksV2Request{
			SessionId: "sess-finalize-bound-v2",
			UserId:    strategyTestUserID,
			Chunks: []*portfoliov1.StrategyIndicatorChunkFinalizationV2{{
				StreamKey:        "binance:spot:BTCUSDT:1m",
				IndicatorKey:     "alpha",
				ExpectedRevision: 1025,
			}},
		},
	)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("status = %v, error = %v", status.Code(err), err)
	}
}

func TestSaveStrategyIndicatorsV2LoadsImmutableDefinitionForLaterChunk(t *testing.T) {
	repo := newSessionStubRepo()
	const sessionID = "sess-later-v2-chunk"
	const streamKey = "binance:spot:BTCUSDT:1m"
	repo.sessions[sessionID] = domain.StrategySession{
		SessionID:  sessionID,
		UserID:     strategyTestUserID,
		StrategyID: 9,
	}
	repo.indicatorDefinitionsV2 = []domain.StrategyIndicatorDefinitionV2{{
		SessionID:       sessionID,
		StrategyID:      9,
		StreamKey:       streamKey,
		IndicatorKey:    "alpha",
		Type:            "line",
		Pane:            "strategy",
		ConfigJSON:      "{}",
		ProtocolVersion: 2,
	}}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	_, err := svc.SaveStrategyIndicatorsV2(
		context.Background(),
		&portfoliov1.SaveStrategyIndicatorsV2Request{
			SessionId: sessionID,
			UserId:    strategyTestUserID,
			Chunks: []*portfoliov1.StrategyIndicatorChunkV2{{
				StreamKey:       streamKey,
				IndicatorKey:    "alpha",
				StartTimeMs:     1_000,
				EndTimeMs:       1_000,
				IntervalMs:      60_000,
				Count:           1,
				TimesMs:         []int64{1_000},
				ScalarValues:    []*portfoliov1.NullableDoubleV2{{Value: proto.Float64(0)}},
				Revision:        1,
				ProtocolVersion: 2,
			}},
		},
	)
	if err != nil {
		t.Fatalf("later chunk-only save: %v", err)
	}
	if len(repo.indicatorChunksV2) != 1 ||
		repo.indicatorChunksV2[0].ScalarValues[0] == nil ||
		*repo.indicatorChunksV2[0].ScalarValues[0] != 0 {
		t.Fatalf("saved chunks = %+v", repo.indicatorChunksV2)
	}
}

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
