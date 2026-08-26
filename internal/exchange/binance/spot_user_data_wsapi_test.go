package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

func TestSpotUserDataWSAPISignsAcknowledgesRecoversThenDrains(t *testing.T) {
	t.Parallel()

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	serverErrors := make(chan error, 1)
	pongPayload := make(chan string, 1)
	requestSeen := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ws-api/v3" {
			serverErrors <- fmt.Errorf("path = %q, want /ws-api/v3", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErrors <- err
			return
		}
		defer conn.Close()
		conn.SetPongHandler(func(payload string) error {
			select {
			case pongPayload <- payload:
			default:
			}
			return nil
		})

		_, raw, err := conn.ReadMessage()
		if err != nil {
			serverErrors <- fmt.Errorf("read subscription: %w", err)
			return
		}
		var request struct {
			ID     string `json:"id"`
			Method string `json:"method"`
			Params struct {
				APIKey     string `json:"apiKey"`
				Timestamp  int64  `json:"timestamp"`
				RecvWindow int64  `json:"recvWindow"`
				Signature  string `json:"signature"`
			} `json:"params"`
		}
		if err := json.Unmarshal(raw, &request); err != nil {
			serverErrors <- fmt.Errorf("decode subscription: %w", err)
			return
		}
		wantSignature := signQuery("apiKey=key&recvWindow=5000&timestamp=1700000000000", "secret")
		if request.ID != "request-1" || request.Method != "userDataStream.subscribe.signature" ||
			request.Params.APIKey != "key" || request.Params.Timestamp != 1700000000000 ||
			request.Params.RecvWindow != 5000 || request.Params.Signature != wantSignature {
			serverErrors <- fmt.Errorf("unexpected subscription request: %s", raw)
			return
		}
		close(requestSeen)

		if err := conn.WriteJSON(map[string]any{
			"id": "another-request", "status": 200,
			"result": map[string]any{"subscriptionId": 99},
		}); err != nil {
			serverErrors <- err
			return
		}
		if err := conn.WriteJSON(map[string]any{
			"id": request.ID, "status": 200,
			"result": map[string]any{"subscriptionId": 7},
		}); err != nil {
			serverErrors <- err
			return
		}
		if err := conn.WriteControl(websocket.PingMessage, []byte("ping-body"), time.Now().Add(time.Second)); err != nil {
			serverErrors <- err
			return
		}
		if err := conn.WriteJSON(map[string]any{
			"subscriptionId": 7,
			"event": map[string]any{
				"e": "executionReport", "E": 1700000000001, "s": "BTCUSDT", "c": "cid-1",
				"S": "BUY", "o": "LIMIT", "f": "GTC", "x": "TRADE", "X": "PARTIALLY_FILLED",
				"i": 1001, "t": 9001, "q": "1.00000000", "l": "0.20000000", "L": "50000.00000000",
				"Y": "10000.00000000", "z": "0.20000000", "Z": "10000.00000000", "n": "0.00001000", "N": "BNB",
			},
		}); err != nil {
			serverErrors <- err
			return
		}
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	recoveryStarted := make(chan struct{})
	releaseRecovery := make(chan struct{})
	events := make(chan adapter.UserDataOrderEvent, 1)
	client := spotUserDataWSAPI{
		endpoints: Endpoints{WSBaseURL: "ws" + strings.TrimPrefix(server.URL, "http") + "/ws-api/v3"},
		dialer:    websocket.DefaultDialer,
		now:       func() time.Time { return time.UnixMilli(1700000000000) },
		requestID: func() string { return "request-1" },
		backoff:   time.Millisecond,
	}
	done := make(chan error, 1)
	go func() {
		done <- client.listenOnce(ctx, adapter.UserDataStreamRequest{
			Credential: adapter.ParsedCredential{Metadata: map[string]string{"api_key": "key", "api_secret": "secret"}},
			Recover: func(context.Context) error {
				close(recoveryStarted)
				<-releaseRecovery
				return nil
			},
		}, func(_ context.Context, event adapter.UserDataEvent) error {
			if event.Order == nil {
				return nil
			}
			events <- *event.Order
			cancel()
			return nil
		})
	}()

	select {
	case <-requestSeen:
	case err := <-serverErrors:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal("subscription request timed out")
	}
	select {
	case <-recoveryStarted:
	case err := <-serverErrors:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal("recovery did not start")
	}
	select {
	case event := <-events:
		t.Fatalf("event was delivered before recovery completed: %+v", event)
	case <-time.After(30 * time.Millisecond):
	}
	close(releaseRecovery)

	select {
	case got := <-events:
		if got.Symbol != "BTCUSDT" || got.ExchangeTradeID != "9001" || got.FeeAsset != "BNB" || got.LastQuoteQtyDecimal != "10000.00000000" {
			t.Fatalf("unexpected event: %+v", got)
		}
	case err := <-serverErrors:
		t.Fatal(err)
	case err := <-done:
		t.Fatalf("listenOnce exited before buffered event drain: %v", err)
	case <-ctx.Done():
		t.Fatal("buffered event was not drained")
	}
	select {
	case got := <-pongPayload:
		if got != "ping-body" {
			t.Fatalf("pong payload = %q", got)
		}
	case err := <-serverErrors:
		t.Fatal(err)
	case <-time.After(time.Second):
		t.Fatal("matching pong payload was not observed")
	}
	select {
	case err := <-done:
		if err != nil && err != context.Canceled {
			t.Fatalf("listenOnce returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Listen did not stop after cancellation")
	}
}

func TestNoRetiredSpotUserDataStreamEndpoint(t *testing.T) {
	t.Parallel()
	var matches []string
	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			return nil
		}
		raw, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		if strings.Contains(string(raw), "/api/v3/userDataStream") {
			matches = append(matches, path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 0 {
		t.Fatalf("retired Spot listenKey endpoint remains in production sources: %v", matches)
	}
}

func TestSpotUserDataWSAPIReconnectsAfterSubscriptionAndServerTermination(t *testing.T) {
	for _, status := range []int{http.StatusBadRequest, http.StatusInternalServerError} {
		for _, termination := range []string{"serverShutdown", "eventStreamTerminated"} {
			t.Run(fmt.Sprintf("status_%d_%s", status, termination), func(t *testing.T) {
				var connections atomic.Int32
				upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					conn, err := upgrader.Upgrade(w, r, nil)
					if err != nil {
						return
					}
					defer conn.Close()
					attempt := connections.Add(1)
					_, raw, err := conn.ReadMessage()
					if err != nil {
						return
					}
					var request struct {
						ID string `json:"id"`
					}
					if json.Unmarshal(raw, &request) != nil {
						return
					}
					if attempt == 1 {
						_ = conn.WriteJSON(map[string]any{"id": request.ID, "status": status, "error": map[string]any{"msg": "retry"}})
						return
					}
					if conn.WriteJSON(map[string]any{"id": request.ID, "status": 200, "result": map[string]any{"subscriptionId": 7}}) != nil {
						return
					}
					if attempt == 2 {
						_ = conn.WriteJSON(map[string]any{"subscriptionId": 7, "event": map[string]any{"e": termination, "E": 1700000000000}})
						return
					}
					_ = conn.WriteJSON(spotExecutionReportEnvelope(7))
					for {
						if _, _, err := conn.ReadMessage(); err != nil {
							return
						}
					}
				}))
				defer server.Close()

				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				events := make(chan adapter.UserDataOrderEvent, 1)
				client := spotUserDataWSAPI{
					endpoints: Endpoints{WSBaseURL: "ws" + strings.TrimPrefix(server.URL, "http")},
					dialer:    websocket.DefaultDialer, requestID: func() string { return "request-retry" },
					backoff: time.Millisecond, maxBackoff: 2 * time.Millisecond,
				}
				done := make(chan error, 1)
				go func() {
					done <- client.Listen(ctx, spotUserDataRequest(), func(_ context.Context, event adapter.UserDataEvent) error {
						if event.Order == nil {
							return nil
						}
						events <- *event.Order
						cancel()
						return nil
					})
				}()
				select {
				case event := <-events:
					if event.ExchangeTradeID != "9001" || connections.Load() != 3 {
						t.Fatalf("event=%+v connections=%d", event, connections.Load())
					}
				case err := <-done:
					t.Fatalf("Listen stopped before recovery: %v", err)
				case <-time.After(2 * time.Second):
					t.Fatalf("timed out; connections=%d", connections.Load())
				}
			})
		}
	}
}

func TestSpotUserDataWSAPIProactivelyRotatesConnection(t *testing.T) {
	var connections atomic.Int32
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		attempt := connections.Add(1)
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var request struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(raw, &request) != nil {
			return
		}
		if conn.WriteJSON(map[string]any{"id": request.ID, "status": 200, "result": map[string]any{"subscriptionId": 8}}) != nil {
			return
		}
		if attempt >= 2 {
			_ = conn.WriteJSON(spotExecutionReportEnvelope(8))
		}
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	client := spotUserDataWSAPI{
		endpoints: Endpoints{WSBaseURL: "ws" + strings.TrimPrefix(server.URL, "http")},
		dialer:    websocket.DefaultDialer, requestID: func() string { return "request-rotate" },
		connectionLifetime: 10 * time.Millisecond, backoff: time.Millisecond,
	}
	events := make(chan adapter.UserDataOrderEvent, 1)
	go func() {
		_ = client.Listen(ctx, spotUserDataRequest(), func(_ context.Context, event adapter.UserDataEvent) error {
			if event.Order == nil {
				return nil
			}
			events <- *event.Order
			cancel()
			return nil
		})
	}()
	select {
	case <-events:
		if connections.Load() < 2 {
			t.Fatalf("connections=%d, want proactive replacement", connections.Load())
		}
	case <-time.After(time.Second):
		t.Fatalf("rotation timed out; connections=%d", connections.Load())
	}
}

func TestSpotUserDataWSAPIBackoffIsContextCancelable(t *testing.T) {
	requestSeen := make(chan struct{}, 1)
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var request struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(raw, &request) != nil {
			return
		}
		requestSeen <- struct{}{}
		_ = conn.WriteJSON(map[string]any{"id": request.ID, "status": 500})
	}))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	client := spotUserDataWSAPI{
		endpoints: Endpoints{WSBaseURL: "ws" + strings.TrimPrefix(server.URL, "http")},
		dialer:    websocket.DefaultDialer, requestID: func() string { return "request-cancel" }, backoff: 5 * time.Second,
	}
	done := make(chan error, 1)
	go func() {
		done <- client.Listen(ctx, spotUserDataRequest(), func(context.Context, adapter.UserDataEvent) error { return nil })
	}()
	<-requestSeen
	cancel()
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatalf("Listen error=%v, want context.Canceled", err)
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("cancel did not interrupt reconnect backoff")
	}
}

func TestSpotUserDataWSAPIRetriesTransientRecoveryFailure(t *testing.T) {
	var connections atomic.Int32
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		attempt := connections.Add(1)
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var request struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(raw, &request) != nil {
			return
		}
		if conn.WriteJSON(map[string]any{"id": request.ID, "status": 200, "result": map[string]any{"subscriptionId": 9}}) != nil {
			return
		}
		if attempt >= 2 {
			_ = conn.WriteJSON(spotExecutionReportEnvelope(9))
		}
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var recoveries atomic.Int32
	req := spotUserDataRequest()
	req.Recover = func(context.Context) error {
		if recoveries.Add(1) == 1 {
			return fmt.Errorf("temporary portfolio database error")
		}
		return nil
	}
	client := spotUserDataWSAPI{
		endpoints: Endpoints{WSBaseURL: "ws" + strings.TrimPrefix(server.URL, "http")},
		dialer:    websocket.DefaultDialer, requestID: func() string { return "request-recover-retry" }, backoff: time.Millisecond,
	}
	events := make(chan adapter.UserDataOrderEvent, 1)
	done := make(chan error, 1)
	go func() {
		done <- client.Listen(ctx, req, func(_ context.Context, event adapter.UserDataEvent) error {
			if event.Order == nil {
				return nil
			}
			events <- *event.Order
			cancel()
			return nil
		})
	}()
	select {
	case <-events:
		if recoveries.Load() != 2 || connections.Load() != 2 {
			t.Fatalf("recoveries=%d connections=%d", recoveries.Load(), connections.Load())
		}
	case err := <-done:
		t.Fatalf("Listen treated transient recovery failure as terminal: %v", err)
	case <-time.After(time.Second):
		t.Fatalf("recovery retry timed out: recoveries=%d connections=%d", recoveries.Load(), connections.Load())
	}
}

func spotUserDataRequest() adapter.UserDataStreamRequest {
	return adapter.UserDataStreamRequest{Credential: adapter.ParsedCredential{Metadata: map[string]string{
		"api_key": "key", "api_secret": "secret",
	}}}
}

func spotExecutionReportEnvelope(subscriptionID int) map[string]any {
	return map[string]any{
		"subscriptionId": subscriptionID,
		"event": map[string]any{
			"e": "executionReport", "E": 1700000000001, "s": "BTCUSDT", "c": "cid-1",
			"S": "BUY", "o": "LIMIT", "f": "GTC", "x": "TRADE", "X": "FILLED",
			"i": 1001, "t": 9001, "q": "1.00000000", "l": "1.00000000", "L": "50000.00000000",
			"Y": "50000.00000000", "z": "1.00000000", "Z": "50000.00000000", "n": "0.00001000", "N": "BNB",
		},
	}
}
