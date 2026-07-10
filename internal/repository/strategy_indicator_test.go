package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
)

func TestStrategyIndicatorRepositoryChunkUpsertIsMonotonic(t *testing.T) {
	repo, ctx := notificationTestRepo(t)
	user := createNotificationTestUser(t, ctx, repo)
	portfolioID, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID:      user.ID,
		Name:        fmt.Sprintf("indicator-monotonic-%d", time.Now().UnixNano()),
		Description: "indicator monotonic repository test",
		Environment: domain.EnvironmentBacktest,
		Status:      domain.PortfolioStatusActive,
		CreatedAt:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create portfolio: %v", err)
	}
	sessionID := fmt.Sprintf("sess-indicators-monotonic-%d", time.Now().UnixNano())
	streamKey := "binance:perpetual_futures:ETHUSDT:1m"
	t.Cleanup(func() {
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM strategy_indicator_chunks WHERE session_id = $1`, sessionID)
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM strategy_indicator_definitions WHERE session_id = $1`, sessionID)
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM strategy_sessions WHERE session_id = $1`, sessionID)
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM portfolios WHERE portfolio_id = $1`, portfolioID)
	})
	if err := repo.SaveSession(ctx, domain.StrategySession{
		SessionID: sessionID, PortfolioID: portfolioID, UserID: user.ID, StrategyID: 9,
		Environment: domain.EnvironmentBacktest, Status: "running", Interval: "1m",
		RuntimeID: "rt-indicator-monotonic", RuntimeSource: "hosted",
		RuntimeName: "indicator monotonic runtime", SessionType: "backtest",
		RuntimeVersion: "test", StartedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("save session: %v", err)
	}
	defsSaved, chunksSaved, err := repo.SaveStrategyIndicators(ctx, sessionID, []domain.StrategyIndicatorDefinition{{
		SessionID: sessionID, StrategyID: 9, StreamKey: streamKey,
		IndicatorKey: "alpha_score", Name: "Alpha Score", Type: "line",
		Pane: "strategy", ConfigJSON: "{}",
	}}, nil)
	if err != nil || defsSaved != 1 || chunksSaved != 0 {
		t.Fatalf("save definition = %d/%d, %v; want 1/0, nil", defsSaved, chunksSaved, err)
	}

	open := domain.StrategyIndicatorChunk{
		SessionID: sessionID, StreamKey: streamKey, IndicatorKey: "alpha_score",
		ChunkIndex: 0, StartTimeMS: 1000, EndTimeMS: 2000, IntervalMS: 1000,
		Count: 2, ValuesJSON: `{"values":[1,2],"times":null}`, Finalized: false,
	}
	assertIndicatorChunksSaved(t, repo, ctx, sessionID, open, 1)

	originalUpdatedAt := queryIndicatorChunkUpdatedAt(t, repo, ctx, open)
	time.Sleep(10 * time.Millisecond)
	assertIndicatorChunksSaved(t, repo, ctx, sessionID, open, 0)
	if got := queryIndicatorChunkUpdatedAt(t, repo, ctx, open); !got.Equal(originalUpdatedAt) {
		t.Fatalf("identical upsert changed updated_at: %v -> %v", originalUpdatedAt, got)
	}

	stale := open
	stale.Count = 1
	stale.EndTimeMS = 1000
	stale.ValuesJSON = `{"values":[9],"times":null}`
	assertIndicatorChunksSaved(t, repo, ctx, sessionID, stale, 0)

	changedTiming := open
	changedTiming.StartTimeMS = 500
	changedTiming.IntervalMS = 500
	changedTiming.Finalized = true
	assertIndicatorChunksSaved(t, repo, ctx, sessionID, changedTiming, 0)

	finalized := open
	finalized.Finalized = true
	assertIndicatorChunksSaved(t, repo, ctx, sessionID, finalized, 1)

	regressed := open
	regressed.Count = 3
	regressed.EndTimeMS = 3000
	regressed.ValuesJSON = `{"values":[1,2,3],"times":null}`
	assertIndicatorChunksSaved(t, repo, ctx, sessionID, regressed, 0)

	got := queryIndicatorChunk(t, repo, ctx, open)
	if !got.Finalized || got.Count != 2 || !jsonEqual(t, got.ValuesJSON, open.ValuesJSON) {
		t.Fatalf("persisted chunk regressed: %+v", got)
	}
}

func assertIndicatorChunksSaved(t *testing.T, repo *TimescaleRepository, ctx context.Context, sessionID string, chunk domain.StrategyIndicatorChunk, want int) {
	t.Helper()
	defsSaved, chunksSaved, err := repo.SaveStrategyIndicators(ctx, sessionID, nil, []domain.StrategyIndicatorChunk{chunk})
	if err != nil {
		t.Fatalf("SaveStrategyIndicators: %v", err)
	}
	if defsSaved != 0 || chunksSaved != want {
		t.Fatalf("saved defs/chunks = %d/%d, want 0/%d", defsSaved, chunksSaved, want)
	}
}

func queryIndicatorChunkUpdatedAt(t *testing.T, repo *TimescaleRepository, ctx context.Context, chunk domain.StrategyIndicatorChunk) time.Time {
	t.Helper()
	var updatedAt time.Time
	if err := repo.db.QueryRowContext(ctx, `
SELECT updated_at FROM strategy_indicator_chunks
WHERE session_id=$1 AND stream_key=$2 AND indicator_key=$3 AND chunk_index=$4`,
		chunk.SessionID, chunk.StreamKey, chunk.IndicatorKey, chunk.ChunkIndex,
	).Scan(&updatedAt); err != nil {
		t.Fatalf("query chunk updated_at: %v", err)
	}
	return updatedAt
}

func queryIndicatorChunk(t *testing.T, repo *TimescaleRepository, ctx context.Context, chunk domain.StrategyIndicatorChunk) domain.StrategyIndicatorChunk {
	t.Helper()
	got := domain.StrategyIndicatorChunk{}
	if err := repo.db.QueryRowContext(ctx, `
SELECT session_id, stream_key, indicator_key, chunk_index, start_time_ms, end_time_ms,
       interval_ms, count, values_json::text, finalized
FROM strategy_indicator_chunks
WHERE session_id=$1 AND stream_key=$2 AND indicator_key=$3 AND chunk_index=$4`,
		chunk.SessionID, chunk.StreamKey, chunk.IndicatorKey, chunk.ChunkIndex,
	).Scan(&got.SessionID, &got.StreamKey, &got.IndicatorKey, &got.ChunkIndex,
		&got.StartTimeMS, &got.EndTimeMS, &got.IntervalMS, &got.Count,
		&got.ValuesJSON, &got.Finalized); err != nil {
		t.Fatalf("query chunk: %v", err)
	}
	return got
}

func jsonEqual(t *testing.T, left, right string) bool {
	t.Helper()
	var leftValue, rightValue any
	if err := json.Unmarshal([]byte(left), &leftValue); err != nil {
		t.Fatalf("decode left JSON: %v", err)
	}
	if err := json.Unmarshal([]byte(right), &rightValue); err != nil {
		t.Fatalf("decode right JSON: %v", err)
	}
	return reflect.DeepEqual(leftValue, rightValue)
}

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
