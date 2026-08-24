package service

import (
	"testing"

	"github.com/hushine-tech/core-service/gen/orderv1"
	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestSpotOrderExactDecimalDescriptorFieldNumbers(t *testing.T) {
	placeOrderRequest := orderv1.File_order_service_proto.Messages().ByName("PlaceOrderRequest")
	assertMessageFieldNumbers(t, placeOrderRequest, map[string]protoreflect.FieldNumber{
		"portfolio_id": 1, "symbol": 2,
		"qty_decimal": 19, "price_decimal": 20, "mark_price_decimal": 21, "spot_risk_snapshot_id": 22,
	})
	assertMessageFieldsAbsent(t, placeOrderRequest, "qty", "price", "mark_price")

	orderIntentEntry := orderv1.File_order_service_proto.Messages().ByName("OrderIntentEntry")
	assertMessageFieldNumbers(t, orderIntentEntry, map[string]protoreflect.FieldNumber{
		"requested_qty_decimal": 21, "requested_price_decimal": 22,
	})
	assertMessageFieldsAbsent(t, orderIntentEntry, "requested_qty", "requested_price")

	orderAttemptEntry := orderv1.File_order_service_proto.Messages().ByName("OrderAttemptEntry")
	assertMessageFieldNumbers(t, orderAttemptEntry, map[string]protoreflect.FieldNumber{
		"requested_qty_decimal": 28, "requested_price_decimal": 29, "mark_price_decimal": 30,
	})
	assertMessageFieldsAbsent(t, orderAttemptEntry, "requested_qty", "requested_price", "mark_price")

	exchangeOrderEntry := orderv1.File_order_service_proto.Messages().ByName("ExchangeOrderEntry")
	assertMessageFieldNumbers(t, exchangeOrderEntry, map[string]protoreflect.FieldNumber{
		"orig_qty_decimal": 32, "executed_qty_decimal": 33, "remaining_qty_decimal": 34,
		"avg_price_decimal": 35, "price_decimal": 36, "cumulative_quote_qty_decimal": 37,
	})
	assertMessageFieldsAbsent(t, exchangeOrderEntry, "orig_qty", "executed_qty", "remaining_qty", "avg_price", "price")

	orderFillEntry := orderv1.File_order_service_proto.Messages().ByName("OrderFillEntry")
	assertMessageFieldNumbers(t, orderFillEntry, map[string]protoreflect.FieldNumber{
		"fee_asset": 22, "qty_decimal": 23, "fill_price_decimal": 24, "fee_decimal": 25, "quote_qty_decimal": 26,
	})
	assertMessageFieldsAbsent(t, orderFillEntry, "qty", "fill_price", "fee")

	fillDeltaEntry := orderv1.File_order_service_proto.Messages().ByName("FillDeltaEntry")
	assertMessageFieldNumbers(t, fillDeltaEntry, map[string]protoreflect.FieldNumber{
		"qty_decimal": 10, "fill_price_decimal": 11, "fee_decimal": 12, "quote_qty_decimal": 13,
	})
	assertMessageFieldsAbsent(t, fillDeltaEntry, "qty", "fill_price", "fee")

	orderStateEntry := orderv1.File_order_service_proto.Messages().ByName("OrderStateEntry")
	assertMessageFieldNumbers(t, orderStateEntry, map[string]protoreflect.FieldNumber{
		"orig_qty_decimal": 10, "executed_qty_decimal": 11, "remaining_qty_decimal": 12,
		"avg_price_decimal": 13, "price_decimal": 14, "cumulative_quote_qty_decimal": 15,
	})
	assertMessageFieldsAbsent(t, orderStateEntry, "orig_qty", "executed_qty", "remaining_qty", "avg_price")
}

func assertMessageFieldsAbsent(t *testing.T, message protoreflect.MessageDescriptor, names ...protoreflect.Name) {
	t.Helper()
	if message == nil {
		t.Fatal("message descriptor is missing")
	}
	for _, name := range names {
		if field := message.Fields().ByName(name); field != nil {
			t.Fatalf("%s.%s=%v, want field absent", message.Name(), name, field)
		}
	}
}

func TestOrderErrorDetailDescriptorFieldNumbers(t *testing.T) {
	assertMessageFieldNumbers(t, orderv1.File_order_service_proto.Messages().ByName("OrderErrorDetail"), map[string]protoreflect.FieldNumber{
		"code": 1, "message": 2, "venue_id": 3, "exchange": 4, "market": 5,
		"symbol": 6, "filter_type": 7, "environment": 8, "retryable": 9, "source": 10,
	})
	for _, messageName := range []protoreflect.Name{"PlaceOrderResponse", "ResolveOrderAttemptResponse"} {
		message := orderv1.File_order_service_proto.Messages().ByName(messageName)
		field := message.Fields().ByName("error")
		if field == nil || field.Number() != 8 || field.Message() == nil || field.Message().Name() != "OrderErrorDetail" {
			t.Fatalf("%s.error=%v, want OrderErrorDetail field 8", messageName, field)
		}
	}
}

func TestSpotRiskFactSnapshotDescriptorFieldNumbers(t *testing.T) {
	assertMessageFieldNumbers(t, portfoliov1.File_portfolio_service_proto.Messages().ByName("SpotRiskFactSnapshot"), map[string]protoreflect.FieldNumber{
		"snapshot_id": 1, "venue_id": 2, "exchange": 3, "environment": 4, "market": 5,
		"symbol": 6, "captured_at": 7, "metadata": 8, "exchange_filters": 9,
		"symbol_filters": 10, "asset_filters": 11, "reference_price_decimal": 12,
		"average_price_decimal": 13, "average_price_mins": 14, "open_orders": 15,
	})
	assertMessageFieldNumbers(t, portfoliov1.File_portfolio_service_proto.Messages().ByName("SpotAssetFilter"), map[string]protoreflect.FieldNumber{
		"filter_type": 1, "asset": 2, "limit": 3,
	})
	assertMessageFieldNumbers(t, portfoliov1.File_portfolio_service_proto.Messages().ByName("PreflightStrategySessionResponse"), map[string]protoreflect.FieldNumber{
		"ok": 1, "issues": 2, "resolved_venues": 3, "spot_risk_snapshots": 4,
	})
	assertMessageFieldNumbers(t, portfoliov1.File_portfolio_service_proto.Messages().ByName("VenueSnapshot"), map[string]protoreflect.FieldNumber{
		"spot_symbols": 12, "spot_account": 13, "spot_risk_snapshot": 14,
	})
}

func TestCloseSpotTargetsDescriptorFieldNumbers(t *testing.T) {
	assertMessageFieldNumbers(t, orderv1.File_order_service_proto.Messages().ByName("SpotCloseTarget"), map[string]protoreflect.FieldNumber{
		"venue_id": 1, "exchange": 2, "market": 3, "symbol": 4,
	})
	assertMessageFieldNumbers(t, orderv1.File_order_service_proto.Messages().ByName("CloseSpotTargetsRequest"), map[string]protoreflect.FieldNumber{
		"portfolio_id": 1, "strategy_id": 2, "session_id": 3, "targets": 4,
		"operation_id": 5, "user_id": 100,
	})
	assertMessageFieldNumbers(t, orderv1.File_order_service_proto.Messages().ByName("SpotCloseTargetResult"), map[string]protoreflect.FieldNumber{
		"target": 1, "base_asset": 2, "planned_qty_decimal": 3, "order_id": 4,
		"status": 5, "code": 6, "message": 7,
	})
	response := orderv1.File_order_service_proto.Messages().ByName("CloseSpotTargetsResponse")
	assertMessageFieldNumbers(t, response, map[string]protoreflect.FieldNumber{
		"status": 1, "code": 2, "results": 3, "final_snapshots": 4,
		"reconciliation_run_id": 5, "reconciliation_required": 6, "operation_id": 7,
	})
	finalSnapshots := response.Fields().ByName("final_snapshots")
	if finalSnapshots == nil || finalSnapshots.Message() == nil || finalSnapshots.Message().FullName() != "portfolio.v1.VenueSnapshot" {
		t.Fatalf("CloseSpotTargetsResponse.final_snapshots=%v, want portfolio.v1.VenueSnapshot", finalSnapshots)
	}
	service := orderv1.File_order_service_proto.Services().ByName("OrderService")
	if service == nil || service.Methods().ByName("CloseSpotTargets") == nil {
		t.Fatal("OrderService.CloseSpotTargets descriptor is missing")
	}
}

func assertMessageFieldNumbers(t *testing.T, message protoreflect.MessageDescriptor, want map[string]protoreflect.FieldNumber) {
	t.Helper()
	if message == nil {
		t.Fatal("message descriptor is missing")
	}
	for name, number := range want {
		field := message.Fields().ByName(protoreflect.Name(name))
		if field == nil || field.Number() != number {
			t.Fatalf("%s.%s=%v, want field %d", message.Name(), name, field, number)
		}
	}
}
