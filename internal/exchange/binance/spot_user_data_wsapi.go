package binance

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

const (
	spotUserDataMethod             = "userDataStream.subscribe.signature"
	defaultSpotRecvWindowMS        = int64(5000)
	defaultSpotSubscriptionTimeout = 15 * time.Second
	defaultSpotConnectionLifetime  = 23*time.Hour + 55*time.Minute
	defaultSpotEventBufferSize     = 1024
	defaultSpotReconnectMaxBackoff = 30 * time.Second
)

type spotUserDataWSAPI struct {
	endpoints          Endpoints
	dialer             *websocket.Dialer
	now                func() time.Time
	requestID          func() string
	recvWindowMS       int64
	subscribeTimeout   time.Duration
	connectionLifetime time.Duration
	backoff            time.Duration
	maxBackoff         time.Duration
	eventBufferSize    int
}

type spotUserDataSubscriptionRequest struct {
	ID     string                         `json:"id"`
	Method string                         `json:"method"`
	Params spotUserDataSubscriptionParams `json:"params"`
}

type spotUserDataSubscriptionParams struct {
	APIKey     string `json:"apiKey"`
	Timestamp  int64  `json:"timestamp"`
	RecvWindow int64  `json:"recvWindow"`
	Signature  string `json:"signature"`
}

type spotUserDataSubscriptionResponse struct {
	ID     json.RawMessage `json:"id"`
	Status int             `json:"status"`
	Result struct {
		SubscriptionID json.RawMessage `json:"subscriptionId"`
	} `json:"result"`
	Error json.RawMessage `json:"error"`
}

type spotUserDataEnvelope struct {
	SubscriptionID json.RawMessage `json:"subscriptionId"`
	Event          json.RawMessage `json:"event"`
}

type spotStreamEvent struct {
	event adapter.UserDataEvent
	skip  bool
	err   error
}

func (c spotUserDataWSAPI) Listen(ctx context.Context, req adapter.UserDataStreamRequest, handle func(context.Context, adapter.UserDataEvent) error) error {
	if _, _, err := spotWSAPICredential(req.Credential); err != nil {
		return err
	}
	backoff := c.backoff
	if backoff <= 0 {
		backoff = defaultUserDataReconnectBackoff
	}
	maxBackoff := c.maxBackoff
	if maxBackoff <= 0 {
		maxBackoff = defaultSpotReconnectMaxBackoff
	}
	for {
		err := c.listenOnce(ctx, req, handle)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var handlerErr userDataHandlerError
		if errors.As(err, &handlerErr) {
			return handlerErr.err
		}
		if err := waitForUserDataReconnect(ctx, backoff); err != nil {
			return err
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

func (c spotUserDataWSAPI) listenOnce(ctx context.Context, req adapter.UserDataStreamRequest, handle func(context.Context, adapter.UserDataEvent) error) error {
	apiKey, apiSecret, err := spotWSAPICredential(req.Credential)
	if err != nil {
		return err
	}
	dialer := c.dialer
	if dialer == nil {
		dialer = websocket.DefaultDialer
	}
	conn, _, err := dialer.DialContext(ctx, spotWSAPIEndpoint(c.endpoints.WSBaseURL), nil)
	if err != nil {
		return fmt.Errorf("connect binance Spot WebSocket API: %w", err)
	}
	defer conn.Close()
	conn.SetPingHandler(func(payload string) error {
		return conn.WriteControl(websocket.PongMessage, []byte(payload), time.Now().Add(5*time.Second))
	})

	requestID := c.newRequestID()
	now := c.currentTime()
	recvWindow := c.recvWindowMS
	if recvWindow <= 0 {
		recvWindow = defaultSpotRecvWindowMS
	}
	signingValues := url.Values{}
	signingValues.Set("apiKey", apiKey)
	signingValues.Set("recvWindow", strconv.FormatInt(recvWindow, 10))
	signingValues.Set("timestamp", strconv.FormatInt(now.UnixMilli(), 10))
	request := spotUserDataSubscriptionRequest{
		ID:     requestID,
		Method: spotUserDataMethod,
		Params: spotUserDataSubscriptionParams{
			APIKey:     apiKey,
			Timestamp:  now.UnixMilli(),
			RecvWindow: recvWindow,
			Signature:  signQuery(signingValues.Encode(), apiSecret),
		},
	}
	if err := conn.WriteJSON(request); err != nil {
		return fmt.Errorf("subscribe binance Spot user data stream: %w", err)
	}

	subscriptionID, preAcknowledgement, err := c.awaitAcknowledgement(conn, requestID)
	if err != nil {
		return err
	}

	bufferSize := c.eventBufferSize
	if bufferSize <= 0 {
		bufferSize = defaultSpotEventBufferSize
	}
	incoming := make(chan userDataStreamMessage, bufferSize)
	go readSpotUserDataMessages(conn, incoming)

	if req.Recover != nil {
		if err := req.Recover(ctx); err != nil {
			return fmt.Errorf("recover binance Spot user data stream: %w", err)
		}
	}
	for _, payload := range preAcknowledgement {
		if err := c.deliverEnvelope(ctx, payload, subscriptionID, handle); err != nil {
			return err
		}
	}
	for {
		select {
		case message := <-incoming:
			if message.err != nil {
				return fmt.Errorf("read binance Spot WebSocket API: %w", message.err)
			}
			if err := c.deliverEnvelope(ctx, message.payload, subscriptionID, handle); err != nil {
				return err
			}
		default:
			if req.Ready != nil {
				req.Ready()
			}
			return c.consumeSpotStream(ctx, incoming, subscriptionID, handle)
		}
	}
}

func (c spotUserDataWSAPI) awaitAcknowledgement(conn *websocket.Conn, requestID string) (string, [][]byte, error) {
	timeout := c.subscribeTimeout
	if timeout <= 0 {
		timeout = defaultSpotSubscriptionTimeout
	}
	if err := conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		return "", nil, err
	}
	defer conn.SetReadDeadline(time.Time{})
	buffered := make([][]byte, 0)
	for {
		_, payload, err := conn.ReadMessage()
		if err != nil {
			return "", nil, fmt.Errorf("await binance Spot subscription acknowledgement: %w", err)
		}
		var response spotUserDataSubscriptionResponse
		if err := json.Unmarshal(payload, &response); err != nil {
			return "", nil, fmt.Errorf("decode binance Spot subscription response: %w", err)
		}
		if len(response.ID) == 0 || string(response.ID) == "null" {
			buffered = append(buffered, append([]byte(nil), payload...))
			continue
		}
		if jsonScalar(response.ID) != requestID {
			continue
		}
		if response.Status != 200 {
			return "", nil, fmt.Errorf("binance Spot subscription HTTP %d", response.Status)
		}
		subscriptionID := jsonScalar(response.Result.SubscriptionID)
		if subscriptionID == "" {
			return "", nil, fmt.Errorf("binance Spot subscription response missing subscriptionId")
		}
		return subscriptionID, buffered, nil
	}
}

func (c spotUserDataWSAPI) consumeSpotStream(ctx context.Context, incoming <-chan userDataStreamMessage, subscriptionID string, handle func(context.Context, adapter.UserDataEvent) error) error {
	lifetime := c.connectionLifetime
	if lifetime <= 0 {
		lifetime = defaultSpotConnectionLifetime
	}
	rotation := time.NewTimer(lifetime)
	defer rotation.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-rotation.C:
			return fmt.Errorf("rotate binance Spot WebSocket API before connection lifetime")
		case message := <-incoming:
			if message.err != nil {
				return fmt.Errorf("read binance Spot WebSocket API: %w", message.err)
			}
			if err := c.deliverEnvelope(ctx, message.payload, subscriptionID, handle); err != nil {
				return err
			}
		}
	}
}

func (c spotUserDataWSAPI) deliverEnvelope(ctx context.Context, payload []byte, subscriptionID string, handle func(context.Context, adapter.UserDataEvent) error) error {
	decoded := decodeSpotStreamEvent(payload, subscriptionID)
	if decoded.err != nil {
		return decoded.err
	}
	if decoded.skip {
		return nil
	}
	if err := handle(ctx, decoded.event); err != nil {
		return userDataHandlerError{err: err}
	}
	return nil
}

func decodeSpotStreamEvent(payload []byte, subscriptionID string) spotStreamEvent {
	var response spotUserDataSubscriptionResponse
	if err := json.Unmarshal(payload, &response); err != nil {
		return spotStreamEvent{err: fmt.Errorf("decode binance Spot stream envelope: %w", err)}
	}
	if len(response.ID) > 0 && string(response.ID) != "null" {
		if response.Status >= 400 {
			return spotStreamEvent{err: fmt.Errorf("binance Spot stream request failed with status %d", response.Status)}
		}
		return spotStreamEvent{skip: true}
	}
	var envelope spotUserDataEnvelope
	if err := json.Unmarshal(payload, &envelope); err != nil {
		return spotStreamEvent{err: fmt.Errorf("decode binance Spot user data envelope: %w", err)}
	}
	if jsonScalar(envelope.SubscriptionID) != subscriptionID {
		return spotStreamEvent{err: fmt.Errorf("binance Spot user data subscriptionId mismatch")}
	}
	if len(envelope.Event) == 0 || string(envelope.Event) == "null" {
		return spotStreamEvent{err: fmt.Errorf("binance Spot user data envelope missing event")}
	}
	var header struct {
		EventType string          `json:"e"`
		EventTime json.RawMessage `json:"E"`
	}
	if err := json.Unmarshal(envelope.Event, &header); err != nil {
		return spotStreamEvent{err: fmt.Errorf("decode binance Spot user data event: %w", err)}
	}
	switch header.EventType {
	case "executionReport":
		event, err := ParseSpotUserDataOrderEvent(envelope.Event)
		if err != nil {
			return spotStreamEvent{err: err}
		}
		order := toAdapterUserDataOrderEvent(event)
		return spotStreamEvent{event: adapter.UserDataEvent{
			Kind:      adapter.UserDataEventOrderUpdate,
			EventTime: order.EventTime,
			Order:     &order,
		}}
	case "serverShutdown", "eventStreamTerminated":
		return spotStreamEvent{err: fmt.Errorf("binance Spot user data stream terminated: %s", header.EventType)}
	default:
		return spotStreamEvent{skip: true}
	}
}

func readSpotUserDataMessages(conn *websocket.Conn, messages chan<- userDataStreamMessage) {
	defer close(messages)
	for {
		_, payload, err := conn.ReadMessage()
		if err != nil {
			messages <- userDataStreamMessage{err: err}
			return
		}
		messages <- userDataStreamMessage{payload: payload}
	}
}

func spotWSAPICredential(credential adapter.ParsedCredential) (string, string, error) {
	apiKey := strings.TrimSpace(credential.Metadata["api_key"])
	apiSecret := strings.TrimSpace(credential.Metadata["api_secret"])
	if apiKey == "" || apiSecret == "" {
		return "", "", fmt.Errorf("%w: missing api_key or api_secret", ErrInvalidCredential)
	}
	return apiKey, apiSecret, nil
}

func spotWSAPIEndpoint(base string) string {
	base = strings.TrimRight(strings.TrimSpace(base), "/")
	if strings.HasSuffix(base, "/ws-api/v3") {
		return base
	}
	return base + "/ws-api/v3"
}

func (c spotUserDataWSAPI) currentTime() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c spotUserDataWSAPI) newRequestID() string {
	if c.requestID != nil {
		return c.requestID()
	}
	var value [16]byte
	if _, err := rand.Read(value[:]); err == nil {
		return hex.EncodeToString(value[:])
	}
	return strconv.FormatInt(time.Now().UnixNano(), 10)
}

func jsonScalar(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return text
	}
	return strings.TrimSpace(string(raw))
}
