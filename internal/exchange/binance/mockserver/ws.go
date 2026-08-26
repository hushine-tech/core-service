package mockserver

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/gorilla/websocket"
)

type wsClient struct {
	listenKey string
	send      chan []byte
}

func (s *Server) registerWSRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/ws/", s.handleWebSocket)
	mux.HandleFunc("/ws-api/v3", s.handleSpotWebSocketAPI)
}

func (s *Server) EmitFuturesOrderEvent(event BinanceOrderEvent) {
	s.broadcastFutures(FuturesOrderTradeUpdate(event))
}

func (s *Server) EmitSpotOrderEvent(event BinanceOrderEvent) {
	s.broadcastSpot(SpotExecutionReport(event))
}

func (s *Server) EmitFuturesAccountUpdate(event BinanceAccountUpdate) {
	s.broadcastFutures(FuturesAccountUpdate(event))
}

func (s *Server) EnqueueFuturesAccountUpdate(event BinanceAccountUpdate, replay bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accountUpdates = append(s.accountUpdates, accountUpdateFrame{
		payload: append(json.RawMessage(nil), FuturesAccountUpdate(event)...),
		replay:  replay,
	})
}

func (s *Server) broadcastFutures(payload []byte) {
	s.mu.Lock()
	clients := make([]*wsClient, 0)
	for _, byClient := range s.listenKeys {
		for client := range byClient {
			clients = append(clients, client)
		}
	}
	s.mu.Unlock()

	for _, client := range clients {
		select {
		case client.send <- payload:
		default:
		}
	}
}

func (s *Server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	listenKey := strings.TrimPrefix(r.URL.Path, "/ws/")
	if strings.TrimSpace(listenKey) == "" {
		http.Error(w, "missing listenKey", http.StatusBadRequest)
		return
	}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	client := &wsClient{listenKey: listenKey, send: make(chan []byte, 16)}
	s.addClient(client)
	defer func() {
		s.removeClient(client)
		_ = conn.Close()
	}()

	for {
		select {
		case <-r.Context().Done():
			return
		case payload := <-client.send:
			if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
				return
			}
		}
	}
}

func (s *Server) addClient(client *wsClient) {
	s.mu.Lock()
	if s.listenKeys[client.listenKey] == nil {
		s.listenKeys[client.listenKey] = make(map[*wsClient]struct{})
	}
	s.listenKeys[client.listenKey][client] = struct{}{}
	queued := append([]accountUpdateFrame(nil), s.accountUpdates...)
	remaining := s.accountUpdates[:0]
	for _, frame := range s.accountUpdates {
		if frame.replay {
			remaining = append(remaining, frame)
		}
	}
	s.accountUpdates = remaining
	s.mu.Unlock()
	if len(queued) > 0 {
		go sendQueuedAccountUpdates(client, queued)
	}
}

func (s *Server) removeClient(client *wsClient) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if clients := s.listenKeys[client.listenKey]; clients != nil {
		delete(clients, client)
	}
}

func sendQueuedAccountUpdates(client *wsClient, frames []accountUpdateFrame) {
	for _, frame := range frames {
		client.send <- append([]byte(nil), frame.payload...)
	}
}

func FuturesAccountUpdate(event BinanceAccountUpdate) []byte {
	balances := make([]map[string]any, 0, len(event.Balances))
	for _, balance := range event.Balances {
		balances = append(balances, map[string]any{
			"a": balance.Asset, "wb": balance.WalletBalance, "cw": balance.CrossWalletBalance, "bc": balance.BalanceChange,
		})
	}
	positions := make([]map[string]any, 0, len(event.Positions))
	for _, position := range event.Positions {
		positions = append(positions, map[string]any{
			"s": position.Symbol, "pa": position.PositionAmount, "ep": position.EntryPrice,
			"bep": position.BreakEvenPrice, "cr": position.AccumulatedRealizedPnl, "up": position.UnrealizedPnl,
			"mt": position.MarginType, "iw": position.IsolatedWallet, "ps": position.PositionSide,
		})
	}
	payload := map[string]any{
		"e": "ACCOUNT_UPDATE", "E": nowMillis(event.EventTime), "T": nowMillis(event.TransactionTime),
		"a": map[string]any{"m": event.Reason, "B": balances, "P": positions},
	}
	encoded, _ := json.Marshal(payload)
	return encoded
}
