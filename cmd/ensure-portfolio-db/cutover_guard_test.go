package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type fakeIndicatorV2Inspector struct {
	legacy       bool
	fresh        bool
	comment      string
	inspectCalls int
}

func (f *fakeIndicatorV2Inspector) indicatorV2SchemaState(context.Context) (bool, bool, error) {
	f.inspectCalls++
	return f.legacy, f.fresh, nil
}

func (f *fakeIndicatorV2Inspector) databaseComment(context.Context, string) (string, error) {
	return f.comment, nil
}

type fakeIndicatorV2Verifier struct {
	ownerMatch bool
	sealMatch  bool
}

func (f fakeIndicatorV2Verifier) verifyAcceptanceOwner(
	context.Context,
	indicatorV2DatabaseInspector,
	string,
	string,
) error {
	if !f.ownerMatch {
		return errors.New("owner mismatch")
	}
	return nil
}

func (f fakeIndicatorV2Verifier) verifyCutoverSeal(string, string) error {
	if !f.sealMatch {
		return errors.New("seal mismatch")
	}
	return nil
}

func TestIndicatorV2CutoverGuard(t *testing.T) {
	tests := []struct {
		name, database, mode      string
		legacyValuesJSON, freshV2 bool
		ownerMatch, sealMatches   bool
		wantCode                  string
	}{
		{
			name: "default shared legacy refuses", database: "portfolio",
			legacyValuesJSON: true,
			wantCode:         "INDICATOR_V2_CUTOVER_AUTH_REQUIRED",
		},
		{
			name:     "unsafe prefixed target refuses",
			database: "hushine_indicator_acceptance_forged", mode: "acceptance",
			legacyValuesJSON: true,
			wantCode:         "INDICATOR_V2_ACCEPTANCE_OWNERSHIP_INVALID",
		},
		{
			name:     "owned acceptance legacy succeeds",
			database: "hushine_indicator_acceptance_run_upgrade", mode: "acceptance",
			legacyValuesJSON: true, ownerMatch: true,
		},
		{
			name: "fresh v2 bootstrap succeeds without seal", database: "portfolio",
			freshV2: true,
		},
		{
			name: "stale cutover seal refuses", database: "portfolio", mode: "cutover",
			legacyValuesJSON: true,
			wantCode:         "INDICATOR_V2_CUTOVER_SEAL_MISMATCH",
		},
		{
			name: "matching explicit cutover succeeds", database: "portfolio", mode: "cutover",
			legacyValuesJSON: true, sealMatches: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			inspector := &fakeIndicatorV2Inspector{
				legacy: test.legacyValuesJSON,
				fresh:  test.freshV2,
			}
			authorized, err := guardIndicatorV2Migration(
				context.Background(),
				indicatorV2MigrationFilename,
				test.database,
				inspector,
				indicatorV2GuardOptions{Mode: test.mode},
				fakeIndicatorV2Verifier{
					ownerMatch: test.ownerMatch,
					sealMatch:  test.sealMatches,
				},
			)
			if test.wantCode == "" {
				if err != nil {
					t.Fatalf("guard: %v", err)
				}
				if authorized != test.legacyValuesJSON {
					t.Fatalf("authorized=%v, legacy=%v", authorized, test.legacyValuesJSON)
				}
				return
			}
			var guardErr *indicatorV2GuardError
			if !errors.As(err, &guardErr) || guardErr.Code != test.wantCode {
				t.Fatalf("guard error=%v, want code %s", err, test.wantCode)
			}
			if authorized {
				t.Fatal("failed guard returned destructive authorization")
			}
		})
	}
}

func TestIndicatorV2CutoverGuardDoesNotAffectOtherMigrations(t *testing.T) {
	inspector := &fakeIndicatorV2Inspector{legacy: true}
	authorized, err := guardIndicatorV2Migration(
		context.Background(),
		"0004_spot_capability_flags.sql",
		"portfolio",
		inspector,
		indicatorV2GuardOptions{},
		fakeIndicatorV2Verifier{},
	)
	if err != nil || authorized {
		t.Fatalf("authorized=%v err=%v", authorized, err)
	}
	if inspector.inspectCalls != 0 {
		t.Fatalf("unrelated migration inspected indicator schema %d times", inspector.inspectCalls)
	}
}

func TestReadPrivateJSONFileRejectsContentBeyondSizeLimit(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "oversized.json")
	content := `{"schema":1}` + strings.Repeat(" ", (1<<20)+1)
	if err := os.WriteFile(filename, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	var value struct {
		Schema int `json:"schema"`
	}

	err := readPrivateJSONFile(filename, &value)

	if err == nil || !strings.Contains(err.Error(), "too large") {
		t.Fatalf("error = %v, want oversized private evidence rejection", err)
	}
}

func TestValidateCommittedSHAMapRequiresCompleteExecutableRepositorySet(t *testing.T) {
	validSHA := strings.Repeat("a", 40)
	complete := map[string]string{
		"core-service":           validSHA,
		"control-panel-service":  validSHA,
		"strategy-library":       validSHA,
		"strategy-service":       validSHA,
		"strategy-debugger-cli":  validSHA,
		"scraper":                validSHA,
		"gateway/quant-handler":  validSHA,
		"gateway/quant-frontend": validSHA,
		"hushine-deploy":         validSHA,
	}
	if err := validateCommittedSHAMap(complete); err != nil {
		t.Fatalf("complete source SHA map rejected: %v", err)
	}

	for repository := range complete {
		t.Run("missing "+repository, func(t *testing.T) {
			incomplete := make(map[string]string, len(complete)-1)
			for name, sha := range complete {
				if name != repository {
					incomplete[name] = sha
				}
			}
			err := validateCommittedSHAMap(incomplete)
			if err == nil || !strings.Contains(err.Error(), repository) {
				t.Fatalf("error = %v, want missing %q rejection", err, repository)
			}
		})
	}

	withUnknown := make(map[string]string, len(complete)+1)
	for repository, sha := range complete {
		withUnknown[repository] = sha
	}
	withUnknown["unknown-service"] = validSHA
	err := validateCommittedSHAMap(withUnknown)
	if err == nil || !strings.Contains(err.Error(), "unknown-service") {
		t.Fatalf("error = %v, want unknown repository rejection", err)
	}
}

func TestVerifyCutoverSealAcceptsEvidenceScriptEnvelope(t *testing.T) {
	sourceSHAs := completeIndicatorV2SHAMap()
	root := t.TempDir()
	runtimeID := "rt-" + strings.Repeat("b", 24)
	chainHash := writePrivateEvidenceForTest(
		t,
		root,
		"chain.json",
		[]byte(`{"schema":1,"phase":"pre","status":"stopped"}`),
	)
	assertionsHash := writePrivateEvidenceForTest(
		t,
		root,
		"assertions.json",
		[]byte(`{"schema":1,"states":{"open-1023":{},"finalized-1024-plus-tail":{},"two-full-plus-tail":{}}}`),
	)
	browserHash := writePrivateEvidenceForTest(
		t,
		root,
		"browser.json",
		[]byte(`{"schema":1,"phase":"pre","actions":[]}`),
	)
	finalizationHash := writePrivateEvidenceForTest(
		t,
		root,
		filepath.Join("coverage", "runtimes", runtimeID, "finalization.json"),
		[]byte(`{"schema_version":1,"state":"complete"}`),
	)
	coexistenceHash := writePrivateEvidenceForTest(
		t,
		root,
		"coexistence.json",
		[]byte(`{"schema":1,"phase":"pre","commands":[]}`),
	)
	screenshotHash := writePrivateEvidenceForTest(
		t,
		root,
		filepath.Join("screenshots", "session.png"),
		[]byte("PNG fixture"),
	)
	commandLogHashes := map[string]string{}
	for _, commandID := range []string{
		"strategy-service-worker-v1-v2",
		"core-indicator-v1-v2",
		"control-indicator-v1-v2",
		"handler-indicator-v1-v2",
	} {
		commandLogHashes[commandID] = writePrivateEvidenceForTest(
			t,
			root,
			filepath.Join("coexistence", commandID+".log"),
			[]byte("PASS "+commandID),
		)
	}
	payload := map[string]any{
		"source_shas":                   sourceSHAs,
		"owner_token":                   strings.Repeat("b", 64),
		"chain_sha256":                  chainHash,
		"assertions_sha256":             assertionsHash,
		"runtime_finalization_sha256":   finalizationHash,
		"browser_sha256":                browserHash,
		"coexistence_manifest_sha256":   coexistenceHash,
		"expected_shas_manifest_sha256": nil,
		"runtime_image_provenance": map[string]any{
			"source_dirty":            false,
			"strategy_service_commit": sourceSHAs["strategy-service"],
			"strategy_library_commit": sourceSHAs["strategy-library"],
			"golang_lib_commit":       strings.Repeat("3", 40),
			"source_state_sha256":     strings.Repeat("4", 64),
			"image_build_id":          "build-1",
		},
		"browser_assertions": map[string]any{
			"chunk_1023": map[string]any{
				"count":     1023,
				"finalized": false,
			},
			"chunk_1025": []any{
				map[string]any{"count": 1024, "finalized": true},
				map[string]any{"count": 1, "finalized": false},
			},
			"chunk_2049":                     []any{1024, 1024, 1},
			"repeat_1023":                    map[string]any{"row_delta": 0, "revision_delta": 0, "updated_at_changed": false},
			"marker_1438":                    map[string]any{"sequence": 1438, "time_ms_equals_open_time": true},
			"close_time_preserved_for_order": true,
			"protocol_version":               2,
			"api_database_hash_equal":        true,
		},
		"coexistence_commands": []any{
			map[string]any{
				"id":             "strategy-service-worker-v1-v2",
				"repository_sha": sourceSHAs["strategy-service"],
				"log_sha256":     commandLogHashes["strategy-service-worker-v1-v2"],
			},
			map[string]any{
				"id":             "core-indicator-v1-v2",
				"repository_sha": sourceSHAs["core-service"],
				"log_sha256":     commandLogHashes["core-indicator-v1-v2"],
			},
			map[string]any{
				"id":             "control-indicator-v1-v2",
				"repository_sha": sourceSHAs["control-panel-service"],
				"log_sha256":     commandLogHashes["control-indicator-v1-v2"],
			},
			map[string]any{
				"id":             "handler-indicator-v1-v2",
				"repository_sha": sourceSHAs["gateway/quant-handler"],
				"log_sha256":     commandLogHashes["handler-indicator-v1-v2"],
			},
		},
		"screenshots": []any{
			map[string]any{
				"path":   "screenshots/session.png",
				"sha256": screenshotHash,
			},
		},
		"databases": map[string]any{
			"market_prefix": "hushine_indicator_chain_run_",
			"portfolio":     "hushine_indicator_chain_run_portfolio",
			"order":         "hushine_indicator_chain_run_order",
			"control_panel": "hushine_indicator_chain_run_control",
			"market":        "hushine_indicator_chain_run_binance_2025",
		},
		"generation":       "generation-" + strings.Repeat("a", 32),
		"runtime_id":       runtimeID,
		"session_id":       strings.Repeat("c", 32),
		"runtime_image":    "runtime:test",
		"runtime_image_id": "sha256:" + strings.Repeat("2", 64),
		"browser_tab_id":   "tab-1",
	}
	canonicalPayload, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(canonicalPayload)
	seal := map[string]any{
		"schema":         1,
		"phase":          "pre",
		"sealed_at":      "2026-07-28T00:00:00Z",
		"payload":        payload,
		"payload_sha256": hex.EncodeToString(digest[:]),
	}
	current := map[string]any{
		"schema":      1,
		"source_shas": sourceSHAs,
	}
	sealFilename := writePrivateJSONForTest(t, root, "seal.json", seal)
	currentFilename := writePrivateJSONForTest(
		t,
		root,
		"current-shas.json",
		current,
	)

	if err := (fileIndicatorV2Verifier{}).verifyCutoverSeal(
		sealFilename,
		currentFilename,
	); err != nil {
		t.Fatalf("verifyCutoverSeal: %v", err)
	}
	if err := os.Remove(filepath.Join(root, "chain.json")); err != nil &&
		!errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if err := (fileIndicatorV2Verifier{}).verifyCutoverSeal(
		sealFilename,
		currentFilename,
	); err == nil {
		t.Fatal("verifyCutoverSeal accepted a seal without its original evidence bundle")
	}
}

func TestVerifyCutoverSealRejectsSourceOnlyEnvelope(t *testing.T) {
	sourceSHAs := completeIndicatorV2SHAMap()
	payload := map[string]any{"source_shas": sourceSHAs}
	canonicalPayload, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(canonicalPayload)
	root := t.TempDir()
	sealFilename := writePrivateJSONForTest(
		t,
		root,
		"seal.json",
		map[string]any{
			"schema":         1,
			"phase":          "pre",
			"sealed_at":      "2026-07-28T00:00:00Z",
			"payload":        payload,
			"payload_sha256": hex.EncodeToString(digest[:]),
		},
	)
	currentFilename := writePrivateJSONForTest(
		t,
		root,
		"current-shas.json",
		map[string]any{"schema": 1, "source_shas": sourceSHAs},
	)

	err = (fileIndicatorV2Verifier{}).verifyCutoverSeal(
		sealFilename,
		currentFilename,
	)
	if err == nil || !strings.Contains(err.Error(), "payload") {
		t.Fatalf("source-only seal error = %v, want incomplete payload rejection", err)
	}
}

func TestVerifyCutoverSealRejectsTamperedPayload(t *testing.T) {
	sourceSHAs := completeIndicatorV2SHAMap()
	payload := map[string]any{"source_shas": sourceSHAs}
	canonicalPayload, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(canonicalPayload)
	payload["source_shas"].(map[string]string)["scraper"] = strings.Repeat("f", 40)
	seal := map[string]any{
		"schema":         1,
		"phase":          "pre",
		"sealed_at":      "2026-07-28T00:00:00Z",
		"payload":        payload,
		"payload_sha256": hex.EncodeToString(digest[:]),
	}
	root := t.TempDir()
	sealFilename := writePrivateJSONForTest(t, root, "seal.json", seal)
	currentFilename := writePrivateJSONForTest(
		t,
		root,
		"current-shas.json",
		map[string]any{"schema": 1, "source_shas": sourceSHAs},
	)

	err = (fileIndicatorV2Verifier{}).verifyCutoverSeal(
		sealFilename,
		currentFilename,
	)
	if err == nil || !strings.Contains(err.Error(), "payload hash mismatch") {
		t.Fatalf("tampered seal error = %v", err)
	}
}

func completeIndicatorV2SHAMap() map[string]string {
	value := strings.Repeat("a", 40)
	return map[string]string{
		"core-service":           value,
		"control-panel-service":  value,
		"strategy-library":       value,
		"strategy-service":       value,
		"strategy-debugger-cli":  value,
		"scraper":                value,
		"gateway/quant-handler":  value,
		"gateway/quant-frontend": value,
		"hushine-deploy":         value,
	}
}

func writePrivateJSONForTest(
	t *testing.T,
	root string,
	name string,
	value any,
) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	filename := filepath.Join(root, name)
	if err := os.WriteFile(filename, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	return filename
}

func writePrivateEvidenceForTest(
	t *testing.T,
	root string,
	name string,
	value []byte,
) string {
	t.Helper()
	filename := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(filename), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filename, value, 0o600); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(value)
	return hex.EncodeToString(digest[:])
}
