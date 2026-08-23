package service

import (
	"testing"

	portfoliov1 "github.com/hushine-tech/core-service/gen/portfoliov1"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestStrategyIndicatorProtoV1Removed(t *testing.T) {
	file := portfoliov1.File_portfolio_service_proto
	service := file.Services().ByName("PortfolioService")
	if service == nil {
		t.Fatal("PortfolioService descriptor is missing")
	}

	for _, name := range []protoreflect.Name{
		"SaveStrategyIndicators",
		"ListStrategyIndicators",
		"ListStrategyIndicatorChunks",
	} {
		if service.Methods().ByName(name) != nil {
			t.Fatalf("V1 method remains: %s", name)
		}
	}

	for _, name := range []protoreflect.Name{
		"StrategyIndicatorChunk",
		"SaveStrategyIndicatorsRequest",
		"ListStrategyIndicatorsRequest",
		"ListStrategyIndicatorChunksRequest",
	} {
		if file.Messages().ByName(name) != nil {
			t.Fatalf("V1 message remains: %s", name)
		}
	}
}
