//go:build integration

package repository

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/lib/pq"
	_ "github.com/lib/pq"
)

func TestStrategyIndicatorV2RepositoryRejectsFinalizedChunkOnFirstSave(
	t *testing.T,
) {
	repo, ctx := newIndicatorV2AcceptanceRepository(t)
	sessionID, streamKey := seedIndicatorV2Session(t, repo, ctx)
	definition := indicatorV2Definition(sessionID, streamKey, "alpha", "line")
	value := 1.25
	chunk := domain.StrategyIndicatorChunkV2{
		SessionID:       sessionID,
		StreamKey:       streamKey,
		IndicatorKey:    "alpha",
		ChunkIndex:      0,
		StartSequence:   0,
		EndSequence:     0,
		StartTimeMS:     1_000,
		EndTimeMS:       1_000,
		IntervalMS:      60_000,
		Count:           1,
		TimesMS:         []int64{1_000},
		ScalarValues:    []*float64{&value},
		Revision:        1,
		Finalized:       true,
		ProtocolVersion: 2,
	}

	_, _, err := repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		[]domain.StrategyIndicatorDefinitionV2{definition},
		[]domain.StrategyIndicatorChunkV2{chunk},
	)

	if !errors.Is(err, ErrConflict) {
		t.Fatalf("SaveStrategyIndicatorsV2 error = %v, want ErrConflict", err)
	}
}

func TestStrategyIndicatorV2RepositoryRejectsPayloadSessionMismatch(
	t *testing.T,
) {
	repo, ctx := newIndicatorV2AcceptanceRepository(t)
	sessionID, streamKey := seedIndicatorV2Session(t, repo, ctx)
	definition := indicatorV2Definition(sessionID, streamKey, "alpha", "line")
	definition.SessionID = "different-session"
	if _, _, err := repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		[]domain.StrategyIndicatorDefinitionV2{definition},
		nil,
	); !errors.Is(err, ErrConflict) {
		t.Fatalf("definition session mismatch error = %v, want ErrConflict", err)
	}

	value := 1.25
	chunk := indicatorV2Chunk(
		sessionID,
		streamKey,
		"alpha",
		[]int64{1_000},
		[]*float64{&value},
		nil,
	)
	chunk.SessionID = "different-session"
	if _, _, err := repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		[]domain.StrategyIndicatorDefinitionV2{
			indicatorV2Definition(sessionID, streamKey, "alpha", "line"),
		},
		[]domain.StrategyIndicatorChunkV2{chunk},
	); !errors.Is(err, ErrConflict) {
		t.Fatalf("chunk session mismatch error = %v, want ErrConflict", err)
	}
}

func TestStrategyIndicatorV2RepositoryTreatsNilMarkersAsEmpty(
	t *testing.T,
) {
	repo, ctx := newIndicatorV2AcceptanceRepository(t)
	sessionID, streamKey := seedIndicatorV2Session(t, repo, ctx)
	definition := indicatorV2Definition(sessionID, streamKey, "alpha", "line")
	value := 1.25
	chunk := domain.StrategyIndicatorChunkV2{
		SessionID:       sessionID,
		StreamKey:       streamKey,
		IndicatorKey:    "alpha",
		ChunkIndex:      0,
		StartSequence:   0,
		EndSequence:     0,
		StartTimeMS:     1_000,
		EndTimeMS:       1_000,
		IntervalMS:      60_000,
		Count:           1,
		TimesMS:         []int64{1_000},
		ScalarValues:    []*float64{&value},
		Markers:         nil,
		Revision:        1,
		ProtocolVersion: 2,
	}

	definitionsSaved, chunksSaved, err := repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		[]domain.StrategyIndicatorDefinitionV2{definition},
		[]domain.StrategyIndicatorChunkV2{chunk},
	)

	if err != nil {
		t.Fatalf("SaveStrategyIndicatorsV2: %v", err)
	}
	if definitionsSaved != 1 || chunksSaved != 1 {
		t.Fatalf(
			"saved definitions/chunks = %d/%d, want 1/1",
			definitionsSaved,
			chunksSaved,
		)
	}
	definitionsSaved, chunksSaved, err = repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		[]domain.StrategyIndicatorDefinitionV2{definition},
		[]domain.StrategyIndicatorChunkV2{chunk},
	)
	if err != nil {
		t.Fatalf("idempotent SaveStrategyIndicatorsV2: %v", err)
	}
	if definitionsSaved != 0 || chunksSaved != 0 {
		t.Fatalf(
			"idempotent saved definitions/chunks = %d/%d, want 0/0",
			definitionsSaved,
			chunksSaved,
		)
	}
}

func TestSessionIndicatorFinalizationRetryPreservesCompletionTime(
	t *testing.T,
) {
	repo, ctx := newIndicatorV2AcceptanceRepository(t)
	sessionID, _ := seedIndicatorV2Session(t, repo, ctx)
	pending := true
	if err := repo.UpdateSessionWithIndicatorFinalization(
		ctx,
		sessionID,
		"finished",
		1024,
		SessionError{DetailJSON: "{}"},
		"runtime-indicator-v2",
		&pending,
		"",
	); err != nil {
		t.Fatalf("finish session with pending finalization: %v", err)
	}
	first, err := repo.GetSession(ctx, sessionID, 0)
	if err != nil {
		t.Fatalf("get first terminal session: %v", err)
	}
	if first.CompletedAt == nil {
		t.Fatal("first terminal session completed_at is nil")
	}
	if !first.IndicatorFinalizationPending {
		t.Fatal("first terminal session finalization pending = false, want true")
	}

	time.Sleep(10 * time.Millisecond)
	if err := repo.UpdateSession(
		ctx,
		sessionID,
		"finished",
		1025,
		"",
		"runtime-indicator-v2",
	); err != nil {
		t.Fatalf("retry terminal session without pending field: %v", err)
	}
	retried, err := repo.GetSession(ctx, sessionID, 0)
	if err != nil {
		t.Fatalf("get retried terminal session: %v", err)
	}
	if !retried.IndicatorFinalizationPending {
		t.Fatal("nil pending update cleared finalization flag")
	}
	if retried.CompletedAt == nil || !retried.CompletedAt.Equal(*first.CompletedAt) {
		t.Fatalf(
			"retry changed completed_at from %v to %v",
			first.CompletedAt,
			retried.CompletedAt,
		)
	}

	pending = false
	time.Sleep(10 * time.Millisecond)
	if err := repo.UpdateSessionWithIndicatorFinalization(
		ctx,
		sessionID,
		"finished",
		1025,
		SessionError{DetailJSON: "{}"},
		"runtime-indicator-v2",
		&pending,
		"",
	); err != nil {
		t.Fatalf("clear terminal finalization pending: %v", err)
	}
	finalized, err := repo.GetSession(ctx, sessionID, 0)
	if err != nil {
		t.Fatalf("get finalized terminal session: %v", err)
	}
	if finalized.IndicatorFinalizationPending {
		t.Fatal("explicit false did not clear finalization pending")
	}
	if finalized.CompletedAt == nil || !finalized.CompletedAt.Equal(*first.CompletedAt) {
		t.Fatalf(
			"finalization acknowledgement changed completed_at from %v to %v",
			first.CompletedAt,
			finalized.CompletedAt,
		)
	}
}

func TestStrategyIndicatorV2RepositoryMonotonicAppendFinalizeAndList(
	t *testing.T,
) {
	repo, ctx := newIndicatorV2AcceptanceRepository(t)
	sessionID, streamKey := seedIndicatorV2Session(t, repo, ctx)
	definitions := []domain.StrategyIndicatorDefinitionV2{
		indicatorV2Definition(sessionID, streamKey, "alpha", "line"),
		indicatorV2Definition(sessionID, streamKey, "trades", "marker"),
	}
	value := 1.25
	alphaOne := indicatorV2Chunk(
		sessionID,
		streamKey,
		"alpha",
		[]int64{1_000},
		[]*float64{&value},
		nil,
	)
	tradesOne := indicatorV2Chunk(
		sessionID,
		streamKey,
		"trades",
		[]int64{1_000},
		nil,
		nil,
	)

	definitionsSaved, chunksSaved, err := repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		definitions,
		[]domain.StrategyIndicatorChunkV2{alphaOne, tradesOne},
	)
	if err != nil {
		t.Fatalf("initial SaveStrategyIndicatorsV2: %v", err)
	}
	if definitionsSaved != 2 || chunksSaved != 2 {
		t.Fatalf(
			"initial saved definitions/chunks = %d/%d, want 2/2",
			definitionsSaved,
			chunksSaved,
		)
	}
	alphaUpdatedAt := indicatorV2ChunkUpdatedAt(t, repo, ctx, alphaOne)
	definitionsSaved, chunksSaved, err = repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		definitions,
		[]domain.StrategyIndicatorChunkV2{alphaOne, tradesOne},
	)
	if err != nil {
		t.Fatalf("idempotent SaveStrategyIndicatorsV2: %v", err)
	}
	if definitionsSaved != 0 || chunksSaved != 0 {
		t.Fatalf(
			"idempotent saved definitions/chunks = %d/%d, want 0/0",
			definitionsSaved,
			chunksSaved,
		)
	}
	if got := indicatorV2ChunkUpdatedAt(t, repo, ctx, alphaOne); !got.Equal(alphaUpdatedAt) {
		t.Fatalf("idempotent retry changed updated_at: %v -> %v", alphaUpdatedAt, got)
	}

	alphaTwo := indicatorV2Chunk(
		sessionID,
		streamKey,
		"alpha",
		[]int64{1_000, 9_000},
		[]*float64{&value, nil},
		nil,
	)
	tradesTwo := indicatorV2Chunk(
		sessionID,
		streamKey,
		"trades",
		[]int64{1_000, 9_000},
		nil,
		[]domain.StrategyIndicatorMarkerV2{{
			Sequence: 1,
			Offset:   1,
			TimeMS:   9_000,
			Text:     "BUY",
			Position: "belowBar",
			Shape:    "arrowUp",
		}},
	)
	_, chunksSaved, err = repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		nil,
		[]domain.StrategyIndicatorChunkV2{alphaTwo, tradesTwo},
	)
	if err != nil {
		t.Fatalf("append SaveStrategyIndicatorsV2: %v", err)
	}
	if chunksSaved != 2 {
		t.Fatalf("append chunks_saved = %d, want 2", chunksSaved)
	}

	conflicts := []struct {
		name  string
		chunk domain.StrategyIndicatorChunkV2
	}{
		{name: "stale revision", chunk: alphaOne},
		{
			name: "changed scalar prefix",
			chunk: func() domain.StrategyIndicatorChunkV2 {
				changed := cloneIndicatorV2Chunk(alphaTwo)
				other := 7.5
				changed.ScalarValues[0] = &other
				return changed
			}(),
		},
		{
			name: "changed time prefix",
			chunk: func() domain.StrategyIndicatorChunkV2 {
				changed := cloneIndicatorV2Chunk(alphaTwo)
				changed.TimesMS[0] = 500
				changed.StartTimeMS = 500
				return changed
			}(),
		},
		{
			name: "save finalized",
			chunk: func() domain.StrategyIndicatorChunkV2 {
				changed := cloneIndicatorV2Chunk(alphaTwo)
				changed.Finalized = true
				return changed
			}(),
		},
		{
			name: "late marker for persisted sequence",
			chunk: func() domain.StrategyIndicatorChunkV2 {
				changed := indicatorV2Chunk(
					sessionID,
					streamKey,
					"trades",
					[]int64{1_000, 9_000, 15_000},
					nil,
					append(
						append(
							[]domain.StrategyIndicatorMarkerV2(nil),
							tradesTwo.Markers...,
						),
						domain.StrategyIndicatorMarkerV2{
							Sequence: 0,
							Offset:   0,
							TimeMS:   1_000,
							Text:     "late",
						},
					),
				)
				return changed
			}(),
		},
	}
	for _, test := range conflicts {
		t.Run(test.name, func(t *testing.T) {
			_, _, err := repo.SaveStrategyIndicatorsV2(
				ctx,
				sessionID,
				nil,
				[]domain.StrategyIndicatorChunkV2{test.chunk},
			)
			if !errors.Is(err, ErrConflict) {
				t.Fatalf("SaveStrategyIndicatorsV2 error = %v, want ErrConflict", err)
			}
		})
	}

	if finalized, err := repo.FinalizeStrategyIndicatorChunksV2(
		ctx,
		sessionID,
		[]domain.StrategyIndicatorChunkFinalizationV2{{
			StreamKey:        streamKey,
			IndicatorKey:     "alpha",
			ChunkIndex:       0,
			ExpectedRevision: 1,
		}},
	); !errors.Is(err, ErrConflict) || finalized != 0 {
		t.Fatalf("stale finalize = %d, %v; want 0, ErrConflict", finalized, err)
	}
	finalizations := []domain.StrategyIndicatorChunkFinalizationV2{
		{
			StreamKey:        streamKey,
			IndicatorKey:     "alpha",
			ChunkIndex:       0,
			ExpectedRevision: 2,
		},
		{
			StreamKey:        streamKey,
			IndicatorKey:     "trades",
			ChunkIndex:       0,
			ExpectedRevision: 2,
		},
	}
	if finalized, err := repo.FinalizeStrategyIndicatorChunksV2(
		ctx,
		sessionID,
		finalizations,
	); err != nil || finalized != 2 {
		t.Fatalf("finalize = %d, %v; want 2, nil", finalized, err)
	}
	if finalized, err := repo.FinalizeStrategyIndicatorChunksV2(
		ctx,
		sessionID,
		finalizations,
	); err != nil || finalized != 0 {
		t.Fatalf("idempotent finalize = %d, %v; want 0, nil", finalized, err)
	}

	alphaThree := indicatorV2Chunk(
		sessionID,
		streamKey,
		"alpha",
		[]int64{1_000, 9_000, 15_000},
		[]*float64{&value, nil, &value},
		nil,
	)
	if _, _, err := repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		nil,
		[]domain.StrategyIndicatorChunkV2{alphaThree},
	); !errors.Is(err, ErrConflict) {
		t.Fatalf("append after finalize error = %v, want ErrConflict", err)
	}

	gotDefinitions, err := repo.ListStrategyIndicatorDefinitionsV2(
		ctx,
		sessionID,
		streamKey,
	)
	if err != nil {
		t.Fatalf("ListStrategyIndicatorDefinitionsV2: %v", err)
	}
	if !reflect.DeepEqual(gotDefinitions, definitions) {
		t.Fatalf("definitions = %#v, want %#v", gotDefinitions, definitions)
	}
	gotChunks, err := repo.ListStrategyIndicatorChunksV2(
		ctx,
		StrategyIndicatorChunkFilter{
			SessionID:   sessionID,
			StreamKey:   streamKey,
			StartTimeMS: 1,
			EndTimeMS:   20_000,
		},
	)
	if err != nil {
		t.Fatalf("ListStrategyIndicatorChunksV2: %v", err)
	}
	if len(gotChunks) != 2 {
		t.Fatalf("listed chunks = %d, want 2", len(gotChunks))
	}
	for _, chunk := range gotChunks {
		if !chunk.Finalized || chunk.Revision != 2 {
			t.Fatalf("listed chunk not finalized at revision 2: %+v", chunk)
		}
	}
	if !reflect.DeepEqual(gotChunks[0].TimesMS, []int64{1_000, 9_000}) ||
		len(gotChunks[0].ScalarValues) != 2 ||
		gotChunks[0].ScalarValues[0] == nil ||
		*gotChunks[0].ScalarValues[0] != value ||
		gotChunks[0].ScalarValues[1] != nil {
		t.Fatalf("listed scalar chunk lost sparse actual-time data: %+v", gotChunks[0])
	}
	if !reflect.DeepEqual(gotChunks[1].Markers, tradesTwo.Markers) {
		t.Fatalf("listed markers = %+v, want %+v", gotChunks[1].Markers, tradesTwo.Markers)
	}
}

func TestStrategyIndicatorV2RepositoryConcurrentIdenticalFirstSaveIsIdempotent(
	t *testing.T,
) {
	repo, ctx := newIndicatorV2AcceptanceRepository(t)
	sessionID, streamKey := seedIndicatorV2Session(t, repo, ctx)
	definition := indicatorV2Definition(sessionID, streamKey, "alpha", "line")
	value := 1.25
	chunk := indicatorV2Chunk(
		sessionID,
		streamKey,
		"alpha",
		[]int64{1_000},
		[]*float64{&value},
		nil,
	)

	const callers = 8
	type result struct {
		definitionsSaved int
		chunksSaved      int
		err              error
	}
	start := make(chan struct{})
	results := make(chan result, callers)
	var workers sync.WaitGroup
	for index := 0; index < callers; index++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			definitionsSaved, chunksSaved, err := repo.SaveStrategyIndicatorsV2(
				ctx,
				sessionID,
				[]domain.StrategyIndicatorDefinitionV2{definition},
				[]domain.StrategyIndicatorChunkV2{chunk},
			)
			results <- result{
				definitionsSaved: definitionsSaved,
				chunksSaved:      chunksSaved,
				err:              err,
			}
		}()
	}
	close(start)
	workers.Wait()
	close(results)

	totalDefinitionsSaved := 0
	totalChunksSaved := 0
	for result := range results {
		if result.err != nil {
			t.Fatalf("concurrent SaveStrategyIndicatorsV2: %v", result.err)
		}
		totalDefinitionsSaved += result.definitionsSaved
		totalChunksSaved += result.chunksSaved
	}
	if totalDefinitionsSaved != 1 || totalChunksSaved != 1 {
		t.Fatalf(
			"concurrent saved totals = %d/%d, want 1/1",
			totalDefinitionsSaved,
			totalChunksSaved,
		)
	}
}

func TestStrategyIndicatorV2DatabaseRejectsMutationAfterFinalize(
	t *testing.T,
) {
	repo, ctx := newIndicatorV2AcceptanceRepository(t)
	sessionID, streamKey := seedIndicatorV2Session(t, repo, ctx)
	definition := indicatorV2Definition(sessionID, streamKey, "alpha", "line")
	value := 1.25
	chunk := indicatorV2Chunk(
		sessionID,
		streamKey,
		"alpha",
		[]int64{1_000},
		[]*float64{&value},
		nil,
	)
	if _, _, err := repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		[]domain.StrategyIndicatorDefinitionV2{definition},
		[]domain.StrategyIndicatorChunkV2{chunk},
	); err != nil {
		t.Fatalf("save indicator chunk: %v", err)
	}
	if _, err := repo.db.ExecContext(
		ctx,
		`UPDATE strategy_indicator_chunks
		 SET finalized=TRUE,
		     scalar_values=ARRAY[7.5]::double precision[]
		 WHERE session_id=$1 AND stream_key=$2
		   AND indicator_key='alpha' AND chunk_index=0`,
		sessionID,
		streamKey,
	); err == nil {
		t.Fatal("finalization that also mutates payload unexpectedly succeeded")
	}
	if finalized, err := repo.FinalizeStrategyIndicatorChunksV2(
		ctx,
		sessionID,
		[]domain.StrategyIndicatorChunkFinalizationV2{{
			StreamKey:        streamKey,
			IndicatorKey:     "alpha",
			ChunkIndex:       0,
			ExpectedRevision: 1,
		}},
	); err != nil || finalized != 1 {
		t.Fatalf("finalize = %d, %v; want 1, nil", finalized, err)
	}

	for _, statement := range []string{
		`UPDATE strategy_indicator_chunks
		 SET scalar_values=ARRAY[7.5]::double precision[]
		 WHERE session_id=$1 AND stream_key=$2
		   AND indicator_key='alpha' AND chunk_index=0`,
		`UPDATE strategy_indicator_chunks
		 SET finalized=FALSE
		 WHERE session_id=$1 AND stream_key=$2
		   AND indicator_key='alpha' AND chunk_index=0`,
	} {
		if _, err := repo.db.ExecContext(ctx, statement, sessionID, streamKey); err == nil {
			t.Fatalf("finalized chunk mutation unexpectedly succeeded: %s", statement)
		}
	}
}

func TestStrategyIndicatorV2DatabaseRejectsDefinitionMutation(
	t *testing.T,
) {
	repo, ctx := newIndicatorV2AcceptanceRepository(t)
	sessionID, streamKey := seedIndicatorV2Session(t, repo, ctx)
	definition := indicatorV2Definition(sessionID, streamKey, "alpha", "line")
	if _, _, err := repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		[]domain.StrategyIndicatorDefinitionV2{definition},
		nil,
	); err != nil {
		t.Fatalf("save definition: %v", err)
	}

	if _, err := repo.db.ExecContext(
		ctx,
		`UPDATE strategy_indicator_definitions
		 SET pane='price'
		 WHERE session_id=$1 AND stream_key=$2 AND indicator_key='alpha'`,
		sessionID,
		streamKey,
	); err == nil {
		t.Fatal("immutable indicator definition mutation unexpectedly succeeded")
	}

	if _, err := repo.db.ExecContext(
		ctx,
		`INSERT INTO strategy_indicator_definitions (
		   session_id, strategy_id, stream_key, indicator_key, type, pane,
		   config_json, protocol_version
		 ) VALUES ($1, 1, $2, 'invalid-config', 'line', 'strategy', '[]', 2)`,
		sessionID,
		streamKey,
	); err == nil {
		t.Fatal("non-object indicator config_json unexpectedly succeeded")
	}
}

func TestStrategyIndicatorV2DefinitionConfigComparisonDoesNotRoundLargeJSONNumbers(
	t *testing.T,
) {
	repo, ctx := newIndicatorV2AcceptanceRepository(t)
	sessionID, streamKey := seedIndicatorV2Session(t, repo, ctx)
	definition := indicatorV2Definition(
		sessionID,
		streamKey,
		"large-threshold",
		"line",
	)
	definition.ConfigJSON = `{"threshold":9007199254740992}`
	if _, _, err := repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		[]domain.StrategyIndicatorDefinitionV2{definition},
		nil,
	); err != nil {
		t.Fatalf("save initial definition: %v", err)
	}

	definition.ConfigJSON = `{"threshold":9007199254740992.0}`
	definitionsSaved, _, err := repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		[]domain.StrategyIndicatorDefinitionV2{definition},
		nil,
	)
	if err != nil || definitionsSaved != 0 {
		t.Fatalf(
			"semantically equal large-number retry = (%d, %v), want (0, nil)",
			definitionsSaved,
			err,
		)
	}

	definition.ConfigJSON = `{"threshold":9007199254740993}`
	_, _, err = repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		[]domain.StrategyIndicatorDefinitionV2{definition},
		nil,
	)
	if !errors.Is(err, ErrConflict) {
		t.Fatalf(
			"large-number definition mutation error = %v, want ErrConflict",
			err,
		)
	}
}

func TestStrategyIndicatorV2DatabaseRejectsMalformedMarkersAndArrayBounds(
	t *testing.T,
) {
	repo, ctx := newIndicatorV2AcceptanceRepository(t)
	sessionID, streamKey := seedIndicatorV2Session(t, repo, ctx)
	definitions := []domain.StrategyIndicatorDefinitionV2{
		indicatorV2Definition(sessionID, streamKey, "alpha", "line"),
		indicatorV2Definition(sessionID, streamKey, "trades", "marker"),
	}
	if _, _, err := repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		definitions,
		nil,
	); err != nil {
		t.Fatalf("save definitions: %v", err)
	}

	tests := []struct {
		name         string
		indicatorKey string
		timesSQL     string
		scalarsSQL   string
		markersSQL   string
	}{
		{
			name:         "missing marker identity",
			indicatorKey: "trades",
			timesSQL:     "ARRAY[1000]::bigint[]",
			scalarsSQL:   "ARRAY[]::double precision[]",
			markersSQL:   `'[{}]'::jsonb`,
		},
		{
			name:         "invalid marker position",
			indicatorKey: "trades",
			timesSQL:     "ARRAY[1000]::bigint[]",
			scalarsSQL:   "ARRAY[]::double precision[]",
			markersSQL:   `'[{"sequence":0,"offset":0,"time_ms":1000,"position":"top"}]'::jsonb`,
		},
		{
			name:         "invalid marker shape",
			indicatorKey: "trades",
			timesSQL:     "ARRAY[1000]::bigint[]",
			scalarsSQL:   "ARRAY[]::double precision[]",
			markersSQL:   `'[{"sequence":0,"offset":0,"time_ms":1000,"shape":"triangle"}]'::jsonb`,
		},
		{
			name:         "non-numeric marker price",
			indicatorKey: "trades",
			timesSQL:     "ARRAY[1000]::bigint[]",
			scalarsSQL:   "ARRAY[]::double precision[]",
			markersSQL:   `'[{"sequence":0,"offset":0,"time_ms":1000,"price":"NaN"}]'::jsonb`,
		},
		{
			name:         "non-one-based array bounds",
			indicatorKey: "alpha",
			timesSQL:     "'[0:0]={1000}'::bigint[]",
			scalarsSQL:   "'[0:0]={1.25}'::double precision[]",
			markersSQL:   "'[]'::jsonb",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tx, err := repo.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("begin invalid row transaction: %v", err)
			}
			query := fmt.Sprintf(
				`INSERT INTO strategy_indicator_chunks
				 (session_id, stream_key, indicator_key, chunk_index,
				  start_sequence, end_sequence, start_time_ms, end_time_ms,
				  interval_ms, count, times_ms, scalar_values, markers_json,
				  revision, finalized, protocol_version)
				 VALUES
				 ($1,$2,$3,0,0,0,1000,1000,60000,1,%s,%s,%s,1,FALSE,2)`,
				test.timesSQL,
				test.scalarsSQL,
				test.markersSQL,
			)
			_, err = tx.ExecContext(
				ctx,
				query,
				sessionID,
				streamKey,
				test.indicatorKey,
			)
			_ = tx.Rollback()
			if err == nil {
				t.Fatal("invalid indicator chunk row unexpectedly succeeded")
			}
		})
	}
}

func TestStrategyIndicatorV2DatabaseRejectsInvalidPrimitiveBounds(
	t *testing.T,
) {
	repo, ctx := newIndicatorV2AcceptanceRepository(t)
	sessionID, streamKey := seedIndicatorV2Session(t, repo, ctx)
	definition := indicatorV2Definition(sessionID, streamKey, "alpha", "line")
	if _, _, err := repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		[]domain.StrategyIndicatorDefinitionV2{definition},
		nil,
	); err != nil {
		t.Fatalf("save definition: %v", err)
	}

	type row struct {
		chunkIndex    int
		startSequence int64
		endSequence   int64
		startTimeMS   int64
		endTimeMS     int64
		intervalMS    int64
		count         int
		timesMS       []int64
		scalars       []float64
		revision      int64
		finalized     bool
	}
	valid := row{
		chunkIndex:    0,
		startSequence: 0,
		endSequence:   0,
		startTimeMS:   1_000,
		endTimeMS:     1_000,
		intervalMS:    60_000,
		count:         1,
		timesMS:       []int64{1_000},
		scalars:       []float64{1.25},
		revision:      1,
	}
	tests := []struct {
		name   string
		mutate func(*row)
	}{
		{name: "negative chunk and sequence", mutate: func(value *row) {
			value.chunkIndex = -1
			value.startSequence = -1024
			value.endSequence = -1024
		}},
		{name: "non-positive market time", mutate: func(value *row) {
			value.startTimeMS = 0
			value.endTimeMS = 0
			value.timesMS = []int64{0}
		}},
		{name: "non-positive interval", mutate: func(value *row) {
			value.intervalMS = 0
		}},
		{name: "non-increasing actual times", mutate: func(value *row) {
			value.endSequence = 2
			value.endTimeMS = 900
			value.count = 3
			value.timesMS = []int64{1_000, 2_000, 900}
			value.scalars = []float64{1.25, 2.5, 3.75}
			value.revision = 3
		}},
		{name: "non-finite scalar", mutate: func(value *row) {
			value.scalars = []float64{math.NaN()}
		}},
		{name: "finalized insert", mutate: func(value *row) {
			value.finalized = true
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			candidate := valid
			candidate.timesMS = append([]int64(nil), valid.timesMS...)
			candidate.scalars = append([]float64(nil), valid.scalars...)
			test.mutate(&candidate)
			tx, err := repo.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("begin invalid row transaction: %v", err)
			}
			_, err = tx.ExecContext(
				ctx,
				`INSERT INTO strategy_indicator_chunks
				 (session_id, stream_key, indicator_key, chunk_index,
				  start_sequence, end_sequence, start_time_ms, end_time_ms,
				  interval_ms, count, times_ms, scalar_values, markers_json,
				  revision, finalized, protocol_version)
				 VALUES
				 ($1,$2,'alpha',$3,$4,$5,$6,$7,$8,$9,$10,$11,'[]'::jsonb,
				  $12,$13,2)`,
				sessionID,
				streamKey,
				candidate.chunkIndex,
				candidate.startSequence,
				candidate.endSequence,
				candidate.startTimeMS,
				candidate.endTimeMS,
				candidate.intervalMS,
				candidate.count,
				pq.Array(candidate.timesMS),
				pq.Array(candidate.scalars),
				candidate.revision,
				candidate.finalized,
			)
			_ = tx.Rollback()
			if err == nil {
				t.Fatal("invalid indicator chunk row unexpectedly succeeded")
			}
		})
	}
}

func newIndicatorV2AcceptanceRepository(
	t *testing.T,
) (*TimescaleRepository, context.Context) {
	t.Helper()
	adminDSN := strings.TrimSpace(os.Getenv("HUSHINE_TEST_PG_ADMIN_DSN"))
	if adminDSN == "" {
		t.Skip("HUSHINE_TEST_PG_ADMIN_DSN is required for integration tests")
	}
	admin, err := sql.Open("postgres", adminDSN)
	if err != nil {
		t.Fatalf("open admin database: %v", err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	ctx := context.Background()
	if err := admin.PingContext(ctx); err != nil {
		t.Fatalf("ping admin database: %v", err)
	}

	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatalf("generate acceptance database suffix: %v", err)
	}
	database := fmt.Sprintf(
		"hushine_indicator_acceptance_repo_%d_%s",
		os.Getpid(),
		hex.EncodeToString(suffix[:]),
	)
	if _, err := admin.ExecContext(
		ctx,
		"CREATE DATABASE "+pq.QuoteIdentifier(database),
	); err != nil {
		t.Fatalf("create acceptance database %s: %v", database, err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = admin.ExecContext(
			cleanupCtx,
			`SELECT pg_terminate_backend(pid)
			 FROM pg_stat_activity
			 WHERE datname=$1 AND pid <> pg_backend_pid()`,
			database,
		)
		if _, err := admin.ExecContext(
			cleanupCtx,
			"DROP DATABASE "+pq.QuoteIdentifier(database),
		); err != nil {
			t.Errorf("drop acceptance database %s: %v", database, err)
		}
	})

	targetDSN := indicatorV2DatabaseDSN(t, adminDSN, database)
	db, err := sql.Open("postgres", targetDSN)
	if err != nil {
		t.Fatalf("open acceptance database: %v", err)
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		t.Fatalf("ping acceptance database: %v", err)
	}
	applyIndicatorV2TestMigrations(t, ctx, db)
	if err := db.Close(); err != nil {
		t.Fatalf("close bootstrap connection: %v", err)
	}

	repo, err := NewTimescaleRepository(targetDSN, nil)
	if err != nil {
		t.Fatalf("create acceptance repository: %v", err)
	}
	t.Cleanup(func() { _ = repo.db.Close() })
	return repo, ctx
}

func indicatorV2DatabaseDSN(t *testing.T, adminDSN, database string) string {
	t.Helper()
	parsed, err := url.Parse(adminDSN)
	if err != nil {
		t.Fatalf("parse HUSHINE_TEST_PG_ADMIN_DSN: %v", err)
	}
	if parsed.Scheme != "postgres" && parsed.Scheme != "postgresql" {
		t.Fatalf(
			"HUSHINE_TEST_PG_ADMIN_DSN must be a postgres URL, got %q",
			parsed.Scheme,
		)
	}
	parsed.Path = "/" + database
	return parsed.String()
}

func applyIndicatorV2TestMigrations(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
) {
	t.Helper()
	migrationDir := filepath.Join("..", "storage", "migrations")
	entries, err := os.ReadDir(migrationDir)
	if err != nil {
		t.Fatalf("read migrations: %v", err)
	}
	var filenames []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".sql") {
			filenames = append(filenames, entry.Name())
		}
	}
	sort.Strings(filenames)
	for _, filename := range filenames {
		raw, err := os.ReadFile(filepath.Join(migrationDir, filename))
		if err != nil {
			t.Fatalf("read migration %s: %v", filename, err)
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin migration %s: %v", filename, err)
		}
		if _, err := tx.ExecContext(ctx, string(raw)); err != nil {
			_ = tx.Rollback()
			t.Fatalf("apply migration %s: %v", filename, err)
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO schema_migrations (filename)
			 VALUES ($1)
			 ON CONFLICT (filename) DO NOTHING`,
			filename,
		); err != nil {
			_ = tx.Rollback()
			t.Fatalf("record migration %s: %v", filename, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit migration %s: %v", filename, err)
		}
	}
}

func seedIndicatorV2Session(
	t *testing.T,
	repo *TimescaleRepository,
	ctx context.Context,
) (string, string) {
	t.Helper()
	user, err := repo.CreateUser(ctx, domain.User{
		Username:     fmt.Sprintf("indicator-v2-%d", time.Now().UnixNano()),
		PasswordHash: "test-hash",
		CreatedAt:    time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create indicator V2 user: %v", err)
	}
	portfolioID, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID:      user.ID,
		Name:        "indicator-v2-portfolio",
		Description: "indicator V2 repository acceptance",
		Environment: domain.EnvironmentBacktest,
		Status:      domain.PortfolioStatusActive,
		CreatedAt:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create indicator V2 portfolio: %v", err)
	}
	sessionID := fmt.Sprintf("sess-indicator-v2-%d", time.Now().UnixNano())
	if err := repo.SaveSession(ctx, domain.StrategySession{
		SessionID:      sessionID,
		PortfolioID:    portfolioID,
		UserID:         user.ID,
		StrategyID:     9,
		Environment:    domain.EnvironmentBacktest,
		Status:         "running",
		Interval:       "1m",
		RuntimeID:      "runtime-indicator-v2",
		RuntimeSource:  "hosted",
		RuntimeName:    "indicator V2 acceptance runtime",
		SessionType:    "backtest",
		RuntimeVersion: "test",
		StartedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatalf("save indicator V2 session: %v", err)
	}
	return sessionID, "binance:perpetual_futures:BTCUSDT:1m"
}

func indicatorV2Definition(
	sessionID string,
	streamKey string,
	indicatorKey string,
	indicatorType string,
) domain.StrategyIndicatorDefinitionV2 {
	return domain.StrategyIndicatorDefinitionV2{
		SessionID:       sessionID,
		StrategyID:      9,
		StreamKey:       streamKey,
		IndicatorKey:    indicatorKey,
		Name:            indicatorKey,
		Type:            indicatorType,
		Pane:            "strategy",
		ConfigJSON:      "{}",
		ProtocolVersion: 2,
	}
}

func indicatorV2Chunk(
	sessionID string,
	streamKey string,
	indicatorKey string,
	times []int64,
	scalars []*float64,
	markers []domain.StrategyIndicatorMarkerV2,
) domain.StrategyIndicatorChunkV2 {
	count := uint32(len(times))
	return domain.StrategyIndicatorChunkV2{
		SessionID:       sessionID,
		StreamKey:       streamKey,
		IndicatorKey:    indicatorKey,
		ChunkIndex:      0,
		StartSequence:   0,
		EndSequence:     uint64(count - 1),
		StartTimeMS:     times[0],
		EndTimeMS:       times[len(times)-1],
		IntervalMS:      60_000,
		Count:           count,
		TimesMS:         append([]int64(nil), times...),
		ScalarValues:    append([]*float64(nil), scalars...),
		Markers:         append([]domain.StrategyIndicatorMarkerV2(nil), markers...),
		Revision:        uint64(count),
		ProtocolVersion: 2,
	}
}

func cloneIndicatorV2Chunk(
	chunk domain.StrategyIndicatorChunkV2,
) domain.StrategyIndicatorChunkV2 {
	chunk.TimesMS = append([]int64(nil), chunk.TimesMS...)
	chunk.ScalarValues = append([]*float64(nil), chunk.ScalarValues...)
	chunk.Markers = append(
		[]domain.StrategyIndicatorMarkerV2(nil),
		chunk.Markers...,
	)
	return chunk
}

func indicatorV2ChunkUpdatedAt(
	t *testing.T,
	repo *TimescaleRepository,
	ctx context.Context,
	chunk domain.StrategyIndicatorChunkV2,
) time.Time {
	t.Helper()
	var updatedAt time.Time
	if err := repo.db.QueryRowContext(
		ctx,
		`SELECT updated_at
		 FROM strategy_indicator_chunks
		 WHERE session_id=$1 AND stream_key=$2
		   AND indicator_key=$3 AND chunk_index=$4`,
		chunk.SessionID,
		chunk.StreamKey,
		chunk.IndicatorKey,
		chunk.ChunkIndex,
	).Scan(&updatedAt); err != nil {
		t.Fatalf("query indicator V2 updated_at: %v", err)
	}
	return updatedAt
}
