package httpserver

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/repository"
)

// Handler implements the HTTP REST API for portfolio management.
type Handler struct {
	repo repository.Repository
}

func NewHandler(repo repository.Repository) *Handler {
	return &Handler{repo: repo}
}

// RegisterRoutes attaches all routes to the given mux.
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/portfolios", h.handlePortfolios)
	mux.HandleFunc("/portfolios/", h.handlePortfolioByID)
}

// POST /portfolios — create portfolio
// GET  /portfolios — list all portfolios
func (h *Handler) handlePortfolios(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		h.createPortfolio(w, r)
	case http.MethodGet:
		h.listPortfolios(w, r)
	default:
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

// GET /portfolios/{id} — get portfolio info
func (h *Handler) handlePortfolioByID(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/portfolios/")
	parts := strings.SplitN(path, "/", 2)
	rawID := parts[0]
	if rawID == "" {
		writeError(w, http.StatusBadRequest, "portfolio_id required")
		return
	}
	portfolioID, err := strconv.ParseInt(rawID, 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "portfolio_id must be an integer")
		return
	}

	if len(parts) == 1 {
		// /portfolios/{id}
		switch r.Method {
		case http.MethodGet:
			h.getPortfolio(w, r, portfolioID)
		default:
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
		return
	}

	writeError(w, http.StatusNotFound, "not found")
}

type createPortfolioRequest struct {
	UserID         int64   `json:"user_id"`
	Name           string  `json:"name"`
	Description    string  `json:"description"`
	Environment    int     `json:"environment"`
	SlippageBps    float64 `json:"slippage_bps"`
	DefaultFeeRate float64 `json:"default_fee_rate"`
}

func (h *Handler) createPortfolio(w http.ResponseWriter, r *http.Request) {
	var req createPortfolioRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	if req.Name == "" {
		writeError(w, http.StatusBadRequest, "name is required")
		return
	}
	if req.UserID <= 0 {
		writeError(w, http.StatusBadRequest, "user_id is required")
		return
	}
	feeRate := req.DefaultFeeRate
	if feeRate == 0 {
		feeRate = 0.0004
	}
	portfolio := domain.Portfolio{
		UserID:         req.UserID,
		Name:           strings.TrimSpace(req.Name),
		Description:    strings.TrimSpace(req.Description),
		Environment:    domain.Environment(req.Environment),
		MarginMode:     "cross",
		PositionMode:   "one_way",
		SlippageBps:    req.SlippageBps,
		DefaultFeeRate: feeRate,
		CreatedAt:      time.Now().UTC(),
	}

	ctx := r.Context()
	newID, err := h.repo.CreatePortfolio(ctx, portfolio)
	if err != nil {
		if errors.Is(err, repository.ErrConflict) {
			writeError(w, http.StatusConflict, "portfolio already exists")
			return
		}
		writeError(w, http.StatusInternalServerError, "create portfolio: "+err.Error())
		return
	}
	portfolio.PortfolioID = newID

	writeJSON(w, http.StatusCreated, map[string]any{
		"portfolio_id":  newID,
		"user_id":     portfolio.UserID,
		"name":        portfolio.Name,
		"description": portfolio.Description,
		"environment": int(portfolio.Environment),
		"created_at":  portfolio.CreatedAt,
	})
}

func (h *Handler) listPortfolios(w http.ResponseWriter, r *http.Request) {
	userID, err := parseUserID(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	portfolios, err := h.repo.ListPortfolios(r.Context(), userID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	for i := range portfolios {
		portfolios[i].APIKey = ""
		portfolios[i].APISecret = ""
	}
	writeJSON(w, http.StatusOK, portfolios)
}

func (h *Handler) getPortfolio(w http.ResponseWriter, r *http.Request, portfolioID int64) {
	userID, err := parseUserID(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	portfolio, err := h.repo.GetPortfolio(r.Context(), portfolioID, userID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			writeError(w, http.StatusNotFound, "portfolio not found")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	// Mask secrets in response
	portfolio.APIKey = ""
	portfolio.APISecret = ""
	writeJSON(w, http.StatusOK, portfolio)
}

func parseUserID(r *http.Request) (int64, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("user_id"))
	if raw == "" {
		return 0, errors.New("user_id is required")
	}
	userID, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || userID <= 0 {
		return 0, errors.New("user_id must be a positive integer")
	}
	return userID, nil
}

// --- helpers ---

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// NewMux creates an http.ServeMux with all routes registered.
// Use this when you need to wrap the mux with external middleware.
func NewMux(repo repository.Repository) *http.ServeMux {
	mux := http.NewServeMux()
	h := NewHandler(repo)
	h.RegisterRoutes(mux)
	return mux
}
