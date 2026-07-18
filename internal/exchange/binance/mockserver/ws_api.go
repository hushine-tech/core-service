package mockserver

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/gorilla/websocket"
)

type spotWSAPIClient struct {
	subscriptionID int64
	send           chan []byte
}

type spotWSAPISubscriptionRequest struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params struct {
		APIKey     string `json:"apiKey"`
		Timestamp  int64  `json:"timestamp"`
		RecvWindow int64  `json:"recvWindow"`
		Signature  string `json:"signature"`
	} `json:"params"`
}

func (s *Server) handleSpotWebSocketAPI(w http.ResponseWriter, r *http.Request) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	_, raw, err := conn.ReadMessage()
	if err != nil {
		return
	}
	var request spotWSAPISubscriptionRequest
	if err := json.Unmarshal(raw, &request); err != nil {
		_ = conn.WriteJSON(map[string]any{"id": nil, "status": http.StatusBadRequest, "error": map[string]any{"code": -1100, "msg": "invalid request"}})
		return
	}
	if len(request.ID) == 0 || strings.TrimSpace(request.Method) != "userDataStream.subscribe.signature" ||
		strings.TrimSpace(request.Params.APIKey) == "" || request.Params.Timestamp <= 0 || request.Params.RecvWindow <= 0 ||
		strings.TrimSpace(request.Params.Signature) == "" {
		_ = conn.WriteJSON(map[string]any{"id": request.ID, "status": http.StatusUnauthorized, "error": map[string]any{"code": -2015, "msg": "invalid credentials"}})
		return
	}

	s.mu.Lock()
	subscriptionID := s.nextListenSeq
	s.nextListenSeq++
	client := &spotWSAPIClient{subscriptionID: subscriptionID, send: make(chan []byte, 16)}
	s.spotWSAPIClients[client] = struct{}{}
	s.requestCounts["WS /ws-api/v3"]++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.spotWSAPIClients, client)
		s.mu.Unlock()
	}()

	var requestID any
	if err := json.Unmarshal(request.ID, &requestID); err != nil {
		requestID = nil
	}
	if err := conn.WriteJSON(map[string]any{
		"id": requestID, "status": http.StatusOK,
		"result":     map[string]any{"subscriptionId": subscriptionID},
		"rateLimits": []any{},
	}); err != nil {
		return
	}

	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-readDone:
			return
		case payload := <-client.send:
			if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
				return
			}
		}
	}
}

func (s *Server) broadcastSpot(event []byte) {
	s.mu.Lock()
	clients := make([]*spotWSAPIClient, 0, len(s.spotWSAPIClients))
	for client := range s.spotWSAPIClients {
		clients = append(clients, client)
	}
	s.mu.Unlock()

	for _, client := range clients {
		payload, err := json.Marshal(struct {
			SubscriptionID int64           `json:"subscriptionId"`
			Event          json.RawMessage `json:"event"`
		}{SubscriptionID: client.subscriptionID, Event: json.RawMessage(event)})
		if err != nil {
			continue
		}
		select {
		case client.send <- payload:
		default:
		}
	}
}
