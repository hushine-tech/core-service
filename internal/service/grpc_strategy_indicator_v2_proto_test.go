package service

import (
	"testing"

	portfoliov1 "github.com/hushine-tech/core-service/gen/portfoliov1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestIndicatorProtoV1CoexistsWithV2(t *testing.T) {
	service := portfoliov1.File_portfolio_service_proto.Services().
		ByName("PortfolioService")
	if service == nil {
		t.Fatal("PortfolioService descriptor is missing")
	}
	for _, name := range []protoreflect.Name{
		"SaveStrategyIndicators",
		"ListStrategyIndicators",
		"ListStrategyIndicatorChunks",
		"SaveStrategyIndicatorsV2",
		"FinalizeStrategyIndicatorChunksV2",
		"ListStrategyIndicatorsV2",
		"ListStrategyIndicatorChunksV2",
	} {
		if service.Methods().ByName(name) == nil {
			t.Fatalf("indicator coexistence method is missing: %s", name)
		}
	}

	messages := portfoliov1.File_portfolio_service_proto.Messages()
	for _, name := range []protoreflect.Name{
		"StrategyIndicatorChunk",
		"SaveStrategyIndicatorsRequest",
		"StrategyIndicatorChunkV2",
		"SaveStrategyIndicatorsV2Request",
		"FinalizeStrategyIndicatorChunksV2Request",
	} {
		if messages.ByName(name) == nil {
			t.Fatalf("indicator coexistence message is missing: %s", name)
		}
	}
}

func TestStrategyIndicatorV2ProtoContractPreservesTypedFields(t *testing.T) {
	chunk := &portfoliov1.StrategyIndicatorChunkV2{
		SessionId:     "session-v2",
		StreamKey:     "binance:spot:BTCUSDT:1m",
		IndicatorKey:  "alpha",
		ChunkIndex:    1,
		StartSequence: 1024,
		EndSequence:   1025,
		StartTimeMs:   60_000,
		EndTimeMs:     180_000,
		IntervalMs:    60_000,
		Count:         2,
		TimesMs:       []int64{60_000, 180_000},
		ScalarValues: []*portfoliov1.NullableDoubleV2{
			{Value: proto.Float64(0)},
			{},
		},
		Markers: []*portfoliov1.StrategyIndicatorMarkerV2{{
			Sequence: 1025,
			Offset:   1,
			TimeMs:   180_000,
			Text:     "BUY",
			Price:    proto.Float64(0),
			Color:    "#16a34a",
			Position: "belowBar",
			Shape:    "arrowUp",
		}},
		Revision:        2,
		Finalized:       false,
		ProtocolVersion: 2,
	}

	raw, err := proto.Marshal(chunk)
	if err != nil {
		t.Fatal(err)
	}
	var decoded portfoliov1.StrategyIndicatorChunkV2
	if err := proto.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.GetStartSequence() != 1024 ||
		decoded.GetEndSequence() != 1025 ||
		len(decoded.GetTimesMs()) != 2 ||
		decoded.GetScalarValues()[0].Value == nil ||
		decoded.GetScalarValues()[1].Value != nil ||
		decoded.GetMarkers()[0].Price == nil ||
		decoded.GetProtocolVersion() != 2 {
		t.Fatalf("decoded chunk = %+v", &decoded)
	}

	request := &portfoliov1.UpdateSessionRequest{
		SessionId:                    "session-v2",
		IndicatorFinalizationPending: proto.Bool(true),
	}
	if request.IndicatorFinalizationPending == nil ||
		!request.GetIndicatorFinalizationPending() {
		t.Fatalf("optional finalization state was not preserved: %+v", request)
	}
}
