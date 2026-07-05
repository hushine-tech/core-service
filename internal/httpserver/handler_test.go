package httpserver

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/repository"
)

type fakeRepo struct {
	repository.Repository
	nextID      int64
	portfolios    []domain.Portfolio
	state       domain.OnlinePortfolioInfo
	venueStates map[int64]domain.OnlinePortfolioInfo
}

func (f *fakeRepo) CreatePortfolio(_ context.Context, portfolio domain.Portfolio) (int64, error) {
	if f.nextID == 0 {
		f.nextID = 1
	}
	portfolio.PortfolioID = f.nextID
	f.nextID++
	f.portfolios = append(f.portfolios, portfolio)
	return portfolio.PortfolioID, nil
}

func postPortfolio(t *testing.T, repo *fakeRepo, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/portfolios", bytes.NewReader([]byte(body)))
	rec := httptest.NewRecorder()
	NewHandler(repo).handlePortfolios(rec, req)
	return rec
}

func TestCreatePortfolioRejectsDeprecatedRuntimePayload(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"deprecated mode field", `{"user_id":7,"name":"deprecated","mode":1}`},
		{"credentials", `{"user_id":7,"name":"legacy","environment":1,"api_key":"k","api_secret":"s"}`},
		{"initial balance", `{"user_id":7,"name":"legacy","environment":0,"initial_balance":1000}`},
		{"market modes", `{"user_id":7,"name":"legacy","environment":0,"margin_mode":"cross","position_mode":"one_way"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeRepo{}
			rec := postPortfolio(t, repo, tc.body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
			}
			if len(repo.portfolios) != 0 {
				t.Fatalf("deprecated payload should not write portfolio: portfolios=%+v", repo.portfolios)
			}
		})
	}
}

func TestCreateBacktestPortfolioCreatesPortfolioContextOnly(t *testing.T) {
	repo := &fakeRepo{}
	rec := postPortfolio(t, repo, `{"user_id":7,"name":"bt","environment":0}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body=%s", rec.Code, rec.Body.String())
	}
	if len(repo.portfolios) != 1 {
		t.Fatalf("portfolios len = %d, want 1", len(repo.portfolios))
	}
	if repo.state.PortfolioID != 0 || len(repo.venueStates) != 0 {
		t.Fatalf("portfolio create must not write wallet state: state=%+v venue_states=%+v", repo.state, repo.venueStates)
	}
}

func TestPortfolioWalletEndpointDoesNotExist(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodPut} {
		t.Run(method, func(t *testing.T) {
			req := httptest.NewRequest(method, "/portfolios/7/wallet", nil)
			rec := httptest.NewRecorder()
			NewHandler(&fakeRepo{}).handlePortfolioByID(rec, req)
			if rec.Code != http.StatusNotFound {
				t.Fatalf("status = %d, want 404; body=%s", rec.Code, rec.Body.String())
			}
		})
	}
}
