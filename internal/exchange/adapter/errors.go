package adapter

import (
	"errors"
	"fmt"
)

const (
	CodeRouteUnsupported           = "route_unsupported"
	CodeRouteMismatch              = "route_mismatch"
	CodeCapabilityUnsupported      = "capability_unsupported"
	CodeSpotAccountNetwork         = "SPOT_ACCOUNT_NETWORK"
	CodeSpotAccountSignature       = "SPOT_ACCOUNT_SIGNATURE"
	CodeSpotAccountPermission      = "SPOT_ACCOUNT_PERMISSION"
	CodeSpotAccountTradingDisabled = "SPOT_ACCOUNT_TRADING_DISABLED"
	CodeSpotAccountSchema          = "SPOT_ACCOUNT_SCHEMA"
	CodeSpotSymbolMissing          = "SPOT_SYMBOL_MISSING"
)

var (
	ErrRouteUnsupported      = errors.New(CodeRouteUnsupported)
	ErrRouteMismatch         = errors.New(CodeRouteMismatch)
	ErrCapabilityUnsupported = errors.New(CodeCapabilityUnsupported)
)

type Error struct {
	Code        string
	Route       Route
	Capability  string
	Method      string
	Endpoint    string
	HTTPStatus  int
	BinanceCode int
	Message     string
	Retryable   bool
}

// SpotMetadataError preserves target identity for batch metadata failures.
// Callers may continue validating the partial snapshot returned alongside it.
type SpotMetadataError struct {
	Code    string
	Symbols []string
	Message string
}

func (e SpotMetadataError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
	return e.Code
}

func (e Error) Error() string {
	switch e.Code {
	case CodeRouteUnsupported:
		return fmt.Sprintf("%s: venue_id=%d exchange=%s environment=%s market=%s",
			e.Code,
			e.Route.VenueID,
			e.Route.Exchange.String(),
			e.Route.Environment.String(),
			e.Route.Market.String(),
		)
	case CodeRouteMismatch:
		return fmt.Sprintf("%s: venue_id=%d exchange=%s environment=%s market=%s%s",
			e.Code,
			e.Route.VenueID,
			e.Route.Exchange.String(),
			e.Route.Environment.String(),
			e.Route.Market.String(),
			formatAdapterMessage(e.Message),
		)
	case CodeCapabilityUnsupported:
		if e.Capability != "" {
			return fmt.Sprintf("%s: %s", e.Code, e.Capability)
		}
		return e.Code
	default:
		message := e.Code
		if e.Method != "" || e.Endpoint != "" {
			message += fmt.Sprintf(": method=%s endpoint=%s", e.Method, e.Endpoint)
		}
		if e.HTTPStatus != 0 {
			message += fmt.Sprintf(" status=%d", e.HTTPStatus)
		}
		if e.BinanceCode != 0 {
			message += fmt.Sprintf(" binance_code=%d", e.BinanceCode)
		}
		if e.Message != "" {
			message += ": " + e.Message
		}
		return message
	}
}

func (e Error) Unwrap() error {
	switch e.Code {
	case CodeRouteUnsupported:
		return ErrRouteUnsupported
	case CodeRouteMismatch:
		return ErrRouteMismatch
	case CodeCapabilityUnsupported:
		return ErrCapabilityUnsupported
	default:
		return nil
	}
}

func RouteUnsupported(route Route) error {
	return Error{Code: CodeRouteUnsupported, Route: route}
}

func RouteMismatch(route Route, message string) error {
	return Error{Code: CodeRouteMismatch, Route: route, Message: message}
}

func formatAdapterMessage(message string) string {
	if message == "" {
		return ""
	}
	return ": " + message
}

func CapabilityUnsupported(capability string) error {
	return Error{Code: CodeCapabilityUnsupported, Capability: capability}
}
