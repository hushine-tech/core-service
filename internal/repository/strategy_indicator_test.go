package repository

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
)

func TestStrategyIndicatorRepositorySavesAndListsDefinitionsAndChunks(t *testing.T) {
	repo, ctx := notificationTestRepo(t)
	user := createNotificationTestUser(t, ctx, repo)
	portfolioID, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID:      user.ID,
		Name:        fmt.Sprintf("indicator-portfolio-%d", time.Now().UnixNano()),
		Description: "indicator repository test",
		Environment: domain.EnvironmentBacktest,
		Status:      domain.PortfolioStatusActive,
		CreatedAt:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create portfolio: %v", err)
	}
	sessionID := fmt.Sprintf("sess-indicators-%d", time.Now().UnixNano())
	streamKey := "binance:perpetual_futures:ETHUSDT:1m"
	t.Cleanup(func() {
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM strategy_indicator_chunks WHERE session_id = $1`, sessionID)
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM strategy_indicator_definitions WHERE session_id = $1`, sessionID)
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM strategy_sessions WHERE session_id = $1`, sessionID)
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM portfolios WHERE portfolio_id = $1`, portfolioID)
	})
	if err := repo.SaveSession(ctx, domain.StrategySession{
		SessionID:      sessionID,
		PortfolioID:    portfolioID,
		UserID:         user.ID,
		StrategyID:     9,
		Environment:    domain.EnvironmentBacktest,
		Status:         "running",
		Interval:       "1m",
		RuntimeID:      "rt-indicator-repo",
		RuntimeSource:  "hosted",
		RuntimeName:    "indicator repo runtime",
		SessionType:    "backtest",
		RuntimeVersion: "test",
		StartedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatalf("save session: %v", err)
	}

	defsSaved, chunksSaved, err := repo.SaveStrategyIndicators(ctx, sessionID,
		[]domain.StrategyIndicatorDefinition{{
			SessionID:    sessionID,
			StrategyID:   9,
			StreamKey:    streamKey,
			IndicatorKey: "alpha_score",
			Name:         "Alpha Score",
			Type:         "line",
			Pane:         "strategy",
			ConfigJSON:   "{}",
		}},
		[]domain.StrategyIndicatorChunk{{
			SessionID:    sessionID,
			StreamKey:    streamKey,
			IndicatorKey: "alpha_score",
			ChunkIndex:   0,
			StartTimeMS:  1000,
			EndTimeMS:    2000,
			IntervalMS:   1000,
			Count:        2,
			ValuesJSON:   `{"values":[0.12,0.15],"times":null}`,
			Finalized:    true,
		}},
	)
	if err != nil {
		t.Fatalf("SaveStrategyIndicators: %v", err)
	}
	if defsSaved != 1 || chunksSaved != 1 {
		t.Fatalf("saved defs/chunks = %d/%d, want 1/1", defsSaved, chunksSaved)
	}

	defs, err := repo.ListStrategyIndicatorDefinitions(ctx, sessionID, streamKey)
	if err != nil {
		t.Fatalf("ListStrategyIndicatorDefinitions: %v", err)
	}
	if len(defs) != 1 || defs[0].IndicatorKey != "alpha_score" {
		t.Fatalf("definitions = %+v", defs)
	}

	chunks, err := repo.ListStrategyIndicatorChunks(ctx, StrategyIndicatorChunkFilter{
		SessionID:     sessionID,
		StreamKey:     streamKey,
		IndicatorKeys: []string{"alpha_score"},
		StartTimeMS:   1500,
		EndTimeMS:     2500,
	})
	if err != nil {
		t.Fatalf("ListStrategyIndicatorChunks: %v", err)
	}
	if len(chunks) != 1 || chunks[0].ValuesJSON == "" {
		t.Fatalf("chunks = %+v", chunks)
	}
	if !chunks[0].Finalized {
		t.Fatalf("chunk Finalized = false, want true")
	}
}
