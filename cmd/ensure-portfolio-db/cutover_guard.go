package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"time"
)

const indicatorV2MigrationFilename = "0005_runtime_indicator_v2.sql"
const maxIndicatorV2EvidenceBytes int64 = 1 << 20
const maxIndicatorV2BundleFileBytes int64 = 32 << 20

var (
	acceptanceDatabasePattern = regexp.MustCompile(
		`^hushine_indicator_(acceptance|chain)_[a-z0-9_]+$`,
	)
	ownerTokenPattern                     = regexp.MustCompile(`^[a-fA-F0-9]{64}$`)
	gitSHAPattern                         = regexp.MustCompile(`^[a-f0-9]{40}$`)
	evidenceSHA256Pattern                 = regexp.MustCompile(`^[a-f0-9]{64}$`)
	evidenceGenerationPattern             = regexp.MustCompile(`^generation-[a-f0-9]{32}$`)
	evidenceRuntimeIDPattern              = regexp.MustCompile(`^rt-[a-f0-9]{24}$`)
	evidenceSessionIDPattern              = regexp.MustCompile(`^[a-f0-9]{32}$`)
	evidenceRuntimeImageIDPattern         = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
	evidenceScreenshotPathPattern         = regexp.MustCompile(`^screenshots/[A-Za-z0-9][A-Za-z0-9._-]*$`)
	indicatorV2RequiredSourceRepositories = []string{
		"core-service",
		"control-panel-service",
		"strategy-library",
		"strategy-service",
		"strategy-debugger-cli",
		"scraper",
		"gateway/quant-handler",
		"gateway/quant-frontend",
		"hushine-deploy",
	}
)

type indicatorV2GuardError struct {
	Code    string
	Message string
}

func (e *indicatorV2GuardError) Error() string {
	if e == nil {
		return "indicator V2 cutover guard failed"
	}
	if strings.TrimSpace(e.Message) == "" {
		return e.Code
	}
	return e.Code + ": " + e.Message
}

type indicatorV2DatabaseInspector interface {
	indicatorV2SchemaState(context.Context) (legacyValuesJSON, freshV2 bool, err error)
	databaseComment(context.Context, string) (string, error)
}

type indicatorV2AuthorizationVerifier interface {
	verifyAcceptanceOwner(
		context.Context,
		indicatorV2DatabaseInspector,
		string,
		string,
	) error
	verifyCutoverSeal(string, string) error
}

type indicatorV2GuardOptions struct {
	Mode                string
	AcceptanceOwnerFile string
	PrecutoverSealFile  string
	CurrentSHAsFile     string
}

type sqlIndicatorV2Inspector struct {
	db *sql.DB
}

func (i sqlIndicatorV2Inspector) indicatorV2SchemaState(
	ctx context.Context,
) (bool, bool, error) {
	var legacy bool
	var fresh bool
	err := i.db.QueryRowContext(ctx, `
SELECT
  EXISTS (
    SELECT 1
    FROM information_schema.columns
    WHERE table_schema='public'
      AND table_name='strategy_indicator_chunks'
      AND column_name='values_json'
  ),
  (
    SELECT COUNT(DISTINCT table_name || '.' || column_name) = 10
    FROM information_schema.columns
    WHERE table_schema='public'
      AND (
        (
          table_name='strategy_indicator_chunks'
          AND column_name IN (
            'start_sequence', 'end_sequence', 'times_ms', 'scalar_values',
            'markers_json', 'revision', 'finalized', 'protocol_version'
          )
        )
        OR (
          table_name='strategy_indicator_definitions'
          AND column_name='protocol_version'
        )
        OR (
          table_name='strategy_sessions'
          AND column_name='indicator_finalization_pending'
        )
      )
  )`).Scan(&legacy, &fresh)
	return legacy, fresh, err
}

func (i sqlIndicatorV2Inspector) databaseComment(
	ctx context.Context,
	database string,
) (string, error) {
	var comment sql.NullString
	err := i.db.QueryRowContext(ctx, `
SELECT shobj_description(oid, 'pg_database')
FROM pg_database
WHERE datname=$1`,
		database,
	).Scan(&comment)
	if err != nil {
		return "", err
	}
	if !comment.Valid {
		return "", nil
	}
	return comment.String, nil
}

type fileIndicatorV2Verifier struct{}

type indicatorV2AcceptanceOwner struct {
	Schema     int    `json:"schema"`
	Database   string `json:"database"`
	OwnerToken string `json:"owner_token"`
}

func (fileIndicatorV2Verifier) verifyAcceptanceOwner(
	ctx context.Context,
	inspector indicatorV2DatabaseInspector,
	database string,
	filename string,
) error {
	if !acceptanceDatabasePattern.MatchString(database) {
		return fmt.Errorf("database name is not an owned acceptance target")
	}
	var owner indicatorV2AcceptanceOwner
	if err := readPrivateJSONFile(filename, &owner); err != nil {
		return err
	}
	if owner.Schema != 1 ||
		owner.Database != database ||
		!ownerTokenPattern.MatchString(owner.OwnerToken) {
		return fmt.Errorf("acceptance owner file does not match target")
	}
	comment, err := inspector.databaseComment(ctx, database)
	if err != nil {
		return err
	}
	if comment != "hushine-indicator-acceptance:"+owner.OwnerToken {
		return fmt.Errorf("database ownership comment does not match owner token")
	}
	return nil
}

type indicatorV2CutoverSeal struct {
	Schema        int             `json:"schema"`
	Phase         string          `json:"phase"`
	SealedAt      string          `json:"sealed_at"`
	Payload       json.RawMessage `json:"payload"`
	PayloadSHA256 string          `json:"payload_sha256"`
}

type indicatorV2CurrentSHAs struct {
	Schema     int               `json:"schema"`
	SourceSHAs map[string]string `json:"source_shas"`
}

type indicatorV2SealPayload struct {
	SourceSHAs                 map[string]string                 `json:"source_shas"`
	OwnerToken                 string                            `json:"owner_token"`
	Generation                 string                            `json:"generation"`
	RuntimeID                  string                            `json:"runtime_id"`
	SessionID                  string                            `json:"session_id"`
	RuntimeImage               string                            `json:"runtime_image"`
	RuntimeImageID             string                            `json:"runtime_image_id"`
	RuntimeImageProvenance     indicatorV2RuntimeImageProvenance `json:"runtime_image_provenance"`
	Databases                  indicatorV2EvidenceDatabases      `json:"databases"`
	ChainSHA256                string                            `json:"chain_sha256"`
	AssertionsSHA256           string                            `json:"assertions_sha256"`
	RuntimeFinalizationSHA256  string                            `json:"runtime_finalization_sha256"`
	BrowserSHA256              string                            `json:"browser_sha256"`
	BrowserTabID               string                            `json:"browser_tab_id"`
	BrowserAssertions          indicatorV2BrowserAssertions      `json:"browser_assertions"`
	Screenshots                []indicatorV2EvidenceScreenshot   `json:"screenshots"`
	CoexistenceManifestSHA256  *string                           `json:"coexistence_manifest_sha256"`
	CoexistenceCommands        []indicatorV2CoexistenceCommand   `json:"coexistence_commands"`
	ExpectedSHAsManifestSHA256 *string                           `json:"expected_shas_manifest_sha256"`
}

type indicatorV2RuntimeImageProvenance struct {
	SourceDirty           bool   `json:"source_dirty"`
	StrategyServiceCommit string `json:"strategy_service_commit"`
	StrategyLibraryCommit string `json:"strategy_library_commit"`
	GolangLibCommit       string `json:"golang_lib_commit"`
	SourceStateSHA256     string `json:"source_state_sha256"`
	ImageBuildID          string `json:"image_build_id"`
}

type indicatorV2EvidenceDatabases struct {
	ControlPanel string `json:"control_panel"`
	Market       string `json:"market"`
	MarketPrefix string `json:"market_prefix"`
	Order        string `json:"order"`
	Portfolio    string `json:"portfolio"`
}

type indicatorV2BrowserChunkAssertion struct {
	Count     int  `json:"count"`
	Finalized bool `json:"finalized"`
}

type indicatorV2BrowserRepeatAssertion struct {
	RowDelta         int  `json:"row_delta"`
	RevisionDelta    int  `json:"revision_delta"`
	UpdatedAtChanged bool `json:"updated_at_changed"`
}

type indicatorV2BrowserMarkerAssertion struct {
	Sequence             int  `json:"sequence"`
	TimeMSEqualsOpenTime bool `json:"time_ms_equals_open_time"`
}

type indicatorV2BrowserAssertions struct {
	Chunk1023                  indicatorV2BrowserChunkAssertion   `json:"chunk_1023"`
	Chunk1025                  []indicatorV2BrowserChunkAssertion `json:"chunk_1025"`
	Chunk2049                  []int                              `json:"chunk_2049"`
	Repeat1023                 indicatorV2BrowserRepeatAssertion  `json:"repeat_1023"`
	Marker1438                 indicatorV2BrowserMarkerAssertion  `json:"marker_1438"`
	CloseTimePreservedForOrder bool                               `json:"close_time_preserved_for_order"`
	ProtocolVersion            int                                `json:"protocol_version"`
	APIDatabaseHashEqual       bool                               `json:"api_database_hash_equal"`
}

type indicatorV2EvidenceScreenshot struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

type indicatorV2CoexistenceCommand struct {
	ID            string `json:"id"`
	RepositorySHA string `json:"repository_sha"`
	LogSHA256     string `json:"log_sha256"`
}

func (fileIndicatorV2Verifier) verifyCutoverSeal(
	sealFilename string,
	currentSHAsFilename string,
) error {
	var seal indicatorV2CutoverSeal
	if err := readPrivateJSONFile(sealFilename, &seal); err != nil {
		return err
	}
	var current indicatorV2CurrentSHAs
	if err := readPrivateJSONFile(currentSHAsFilename, &current); err != nil {
		return err
	}
	if seal.Schema != 1 || seal.Phase != "pre" || current.Schema != 1 {
		return fmt.Errorf("cutover seal schema or phase is invalid")
	}
	if _, err := time.Parse(time.RFC3339, seal.SealedAt); err != nil {
		return fmt.Errorf("cutover seal timestamp is invalid")
	}
	canonicalPayload, err := canonicalJSONForHash(seal.Payload)
	if err != nil {
		return fmt.Errorf("cutover seal payload is invalid: %w", err)
	}
	digest := sha256.Sum256(canonicalPayload)
	if !strings.EqualFold(
		seal.PayloadSHA256,
		hex.EncodeToString(digest[:]),
	) {
		return fmt.Errorf("cutover seal payload hash mismatch")
	}
	var payload indicatorV2SealPayload
	if err := decodeStrictJSONValue(seal.Payload, &payload); err != nil {
		return fmt.Errorf("cutover seal payload is invalid: %w", err)
	}
	if err := validatePrecutoverSealPayload(payload); err != nil {
		return err
	}
	if err := validateCommittedSHAMap(current.SourceSHAs); err != nil {
		return err
	}
	if !reflect.DeepEqual(payload.SourceSHAs, current.SourceSHAs) {
		return fmt.Errorf("cutover seal source SHAs do not match current committed SHAs")
	}
	return verifyPrecutoverEvidenceBundle(sealFilename, payload)
}

func verifyPrecutoverEvidenceBundle(
	sealFilename string,
	payload indicatorV2SealPayload,
) error {
	sealFilename = strings.TrimSpace(sealFilename)
	if !filepath.IsAbs(sealFilename) ||
		filepath.Clean(sealFilename) != sealFilename ||
		filepath.Base(sealFilename) != "seal.json" {
		return fmt.Errorf(
			"cutover seal must be an absolute cleaned <evidence-dir>/seal.json path",
		)
	}
	root := filepath.Dir(sealFilename)
	rootInfo, err := os.Lstat(root)
	if err != nil {
		return fmt.Errorf("inspect cutover evidence directory: %w", err)
	}
	if !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf(
			"cutover evidence directory must be a real directory",
		)
	}
	required := []struct {
		path   string
		digest string
	}{
		{"chain.json", payload.ChainSHA256},
		{"assertions.json", payload.AssertionsSHA256},
		{"browser.json", payload.BrowserSHA256},
		{
			filepath.ToSlash(filepath.Join(
				"coverage",
				"runtimes",
				payload.RuntimeID,
				"finalization.json",
			)),
			payload.RuntimeFinalizationSHA256,
		},
		{"coexistence.json", *payload.CoexistenceManifestSHA256},
	}
	for _, evidence := range required {
		if err := verifyEvidenceFileHash(
			root,
			evidence.path,
			evidence.digest,
		); err != nil {
			return err
		}
	}
	for _, screenshot := range payload.Screenshots {
		if err := verifyEvidenceFileHash(
			root,
			screenshot.Path,
			screenshot.SHA256,
		); err != nil {
			return err
		}
	}
	for _, command := range payload.CoexistenceCommands {
		if err := verifyEvidenceFileHash(
			root,
			"coexistence/"+command.ID+".log",
			command.LogSHA256,
		); err != nil {
			return err
		}
	}
	return nil
}

func verifyEvidenceFileHash(
	root string,
	relativePath string,
	expectedDigest string,
) error {
	path, err := secureEvidenceFilePath(root, relativePath)
	if err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf(
			"inspect cutover evidence %s: %w",
			relativePath,
			err,
		)
	}
	if !info.Mode().IsRegular() ||
		info.Mode()&os.ModeSymlink != 0 ||
		info.Mode().Perm() != 0o600 {
		return fmt.Errorf(
			"cutover evidence %s must be a regular 0600 non-symlink file",
			relativePath,
		)
	}
	if info.Size() <= 0 || info.Size() > maxIndicatorV2BundleFileBytes {
		return fmt.Errorf(
			"cutover evidence %s has invalid size",
			relativePath,
		)
	}
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open cutover evidence %s: %w", relativePath, err)
	}
	defer file.Close()
	openedInfo, err := file.Stat()
	if err != nil {
		return fmt.Errorf("stat cutover evidence %s: %w", relativePath, err)
	}
	if !os.SameFile(info, openedInfo) {
		return fmt.Errorf(
			"cutover evidence %s changed while opening",
			relativePath,
		)
	}
	digest := sha256.New()
	if _, err := io.Copy(
		digest,
		io.LimitReader(file, maxIndicatorV2BundleFileBytes+1),
	); err != nil {
		return fmt.Errorf("hash cutover evidence %s: %w", relativePath, err)
	}
	actual := hex.EncodeToString(digest.Sum(nil))
	if !strings.EqualFold(actual, expectedDigest) {
		return fmt.Errorf(
			"cutover evidence %s hash mismatch",
			relativePath,
		)
	}
	return nil
}

func secureEvidenceFilePath(root string, relativePath string) (string, error) {
	relativePath = filepath.FromSlash(strings.TrimSpace(relativePath))
	if relativePath == "" || filepath.IsAbs(relativePath) {
		return "", fmt.Errorf("cutover evidence path is invalid")
	}
	clean := filepath.Clean(relativePath)
	if clean == "." ||
		clean == ".." ||
		strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf(
			"cutover evidence path escapes its directory: %s",
			relativePath,
		)
	}
	current := root
	parts := strings.Split(clean, string(filepath.Separator))
	for index, part := range parts {
		current = filepath.Join(current, part)
		if index == len(parts)-1 {
			break
		}
		info, err := os.Lstat(current)
		if err != nil {
			return "", fmt.Errorf(
				"inspect cutover evidence directory %s: %w",
				part,
				err,
			)
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf(
				"cutover evidence parent %s must be a real directory",
				part,
			)
		}
	}
	return current, nil
}

func decodeStrictJSONValue(raw []byte, destination any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	decoder.UseNumber()
	if err := decoder.Decode(destination); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return fmt.Errorf("payload contains trailing JSON")
		}
		return err
	}
	return nil
}

func validatePrecutoverSealPayload(payload indicatorV2SealPayload) error {
	if err := validateCommittedSHAMap(payload.SourceSHAs); err != nil {
		return err
	}
	if !evidenceSHA256Pattern.MatchString(payload.OwnerToken) ||
		!evidenceGenerationPattern.MatchString(payload.Generation) ||
		!evidenceRuntimeIDPattern.MatchString(payload.RuntimeID) ||
		!evidenceSessionIDPattern.MatchString(payload.SessionID) {
		return fmt.Errorf("cutover seal payload ownership identity is invalid")
	}
	if strings.TrimSpace(payload.RuntimeImage) == "" ||
		strings.ContainsAny(payload.RuntimeImage, "\x00\r\n") ||
		!evidenceRuntimeImageIDPattern.MatchString(payload.RuntimeImageID) ||
		strings.TrimSpace(payload.BrowserTabID) == "" ||
		strings.ContainsAny(payload.BrowserTabID, "\x00\r\n") {
		return fmt.Errorf("cutover seal payload runtime or browser identity is invalid")
	}
	for label, value := range map[string]string{
		"chain_sha256":                payload.ChainSHA256,
		"assertions_sha256":           payload.AssertionsSHA256,
		"runtime_finalization_sha256": payload.RuntimeFinalizationSHA256,
		"browser_sha256":              payload.BrowserSHA256,
	} {
		if !evidenceSHA256Pattern.MatchString(value) {
			return fmt.Errorf("cutover seal payload %s is invalid", label)
		}
	}
	provenance := payload.RuntimeImageProvenance
	if provenance.SourceDirty ||
		provenance.StrategyServiceCommit !=
			payload.SourceSHAs["strategy-service"] ||
		provenance.StrategyLibraryCommit !=
			payload.SourceSHAs["strategy-library"] ||
		!gitSHAPattern.MatchString(provenance.GolangLibCommit) ||
		!evidenceSHA256Pattern.MatchString(provenance.SourceStateSHA256) ||
		strings.TrimSpace(provenance.ImageBuildID) == "" ||
		strings.ContainsAny(provenance.ImageBuildID, "\x00\r\n") {
		return fmt.Errorf("cutover seal payload runtime image provenance is invalid")
	}
	databases := payload.Databases
	if !acceptanceDatabasePattern.MatchString(databases.MarketPrefix) ||
		databases.Portfolio != databases.MarketPrefix+"portfolio" ||
		databases.Order != databases.MarketPrefix+"order" ||
		databases.ControlPanel != databases.MarketPrefix+"control" ||
		databases.Market != databases.MarketPrefix+"binance_2025" {
		return fmt.Errorf("cutover seal payload database ownership is invalid")
	}
	if err := validatePrecutoverBrowserAssertions(
		payload.BrowserAssertions,
	); err != nil {
		return err
	}
	if len(payload.Screenshots) == 0 {
		return fmt.Errorf("cutover seal payload screenshots are missing")
	}
	seenScreenshots := make(map[string]struct{}, len(payload.Screenshots))
	for _, screenshot := range payload.Screenshots {
		if !evidenceScreenshotPathPattern.MatchString(screenshot.Path) ||
			!evidenceSHA256Pattern.MatchString(screenshot.SHA256) {
			return fmt.Errorf("cutover seal payload screenshot is invalid")
		}
		if _, duplicate := seenScreenshots[screenshot.Path]; duplicate {
			return fmt.Errorf("cutover seal payload screenshot is duplicated")
		}
		seenScreenshots[screenshot.Path] = struct{}{}
	}
	if payload.CoexistenceManifestSHA256 == nil ||
		!evidenceSHA256Pattern.MatchString(
			*payload.CoexistenceManifestSHA256,
		) ||
		payload.ExpectedSHAsManifestSHA256 != nil {
		return fmt.Errorf("cutover seal payload phase-specific manifests are invalid")
	}
	expectedCommands := []struct {
		id         string
		repository string
	}{
		{"strategy-service-worker-v1-v2", "strategy-service"},
		{"core-indicator-v1-v2", "core-service"},
		{"control-indicator-v1-v2", "control-panel-service"},
		{"handler-indicator-v1-v2", "gateway/quant-handler"},
	}
	if len(payload.CoexistenceCommands) != len(expectedCommands) {
		return fmt.Errorf("cutover seal payload coexistence commands are incomplete")
	}
	for index, expected := range expectedCommands {
		command := payload.CoexistenceCommands[index]
		if command.ID != expected.id ||
			command.RepositorySHA != payload.SourceSHAs[expected.repository] ||
			!evidenceSHA256Pattern.MatchString(command.LogSHA256) {
			return fmt.Errorf(
				"cutover seal payload coexistence command %d is invalid",
				index,
			)
		}
	}
	return nil
}

func validatePrecutoverBrowserAssertions(
	assertions indicatorV2BrowserAssertions,
) error {
	if assertions.Chunk1023 != (indicatorV2BrowserChunkAssertion{
		Count:     1023,
		Finalized: false,
	}) ||
		!reflect.DeepEqual(
			assertions.Chunk1025,
			[]indicatorV2BrowserChunkAssertion{
				{Count: 1024, Finalized: true},
				{Count: 1, Finalized: false},
			},
		) ||
		!reflect.DeepEqual(assertions.Chunk2049, []int{1024, 1024, 1}) ||
		assertions.Repeat1023 != (indicatorV2BrowserRepeatAssertion{}) ||
		assertions.Marker1438 != (indicatorV2BrowserMarkerAssertion{
			Sequence:             1438,
			TimeMSEqualsOpenTime: true,
		}) ||
		!assertions.CloseTimePreservedForOrder ||
		assertions.ProtocolVersion != 2 ||
		!assertions.APIDatabaseHashEqual {
		return fmt.Errorf("cutover seal payload browser assertions are invalid")
	}
	return nil
}

func canonicalJSONForHash(raw []byte) ([]byte, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("payload contains trailing JSON")
		}
		return nil, err
	}
	return json.Marshal(value)
}

func validateCommittedSHAMap(values map[string]string) error {
	required := make(map[string]struct{}, len(indicatorV2RequiredSourceRepositories))
	for _, repository := range indicatorV2RequiredSourceRepositories {
		required[repository] = struct{}{}
		sha, ok := values[repository]
		if !ok {
			return fmt.Errorf("source SHA for %q is missing", repository)
		}
		if !gitSHAPattern.MatchString(sha) {
			return fmt.Errorf("source SHA for %q is dirty or invalid", repository)
		}
	}
	for repository, sha := range values {
		if _, ok := required[repository]; !ok {
			return fmt.Errorf("source SHA repository %q is unknown", repository)
		}
		if !gitSHAPattern.MatchString(sha) {
			return fmt.Errorf("source SHA for %q is dirty or invalid", repository)
		}
	}
	return nil
}

func readPrivateJSONFile(filename string, out any) error {
	filename = strings.TrimSpace(filename)
	if filename == "" {
		return fmt.Errorf("private evidence filename is required")
	}
	info, err := os.Lstat(filename)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return fmt.Errorf("private evidence must be a regular non-symlink file")
	}
	if info.Mode().Perm() != 0o600 {
		return fmt.Errorf("private evidence mode must be 0600")
	}
	if info.Size() > maxIndicatorV2EvidenceBytes {
		return fmt.Errorf("private evidence is too large")
	}
	file, err := os.Open(filename)
	if err != nil {
		return err
	}
	defer file.Close()
	openedInfo, err := file.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(info, openedInfo) {
		return fmt.Errorf("private evidence changed while opening")
	}
	decoder := json.NewDecoder(io.LimitReader(file, maxIndicatorV2EvidenceBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return fmt.Errorf("private evidence contains trailing JSON")
		}
		return err
	}
	return nil
}

func guardIndicatorV2Migration(
	ctx context.Context,
	filename string,
	database string,
	inspector indicatorV2DatabaseInspector,
	options indicatorV2GuardOptions,
	verifier indicatorV2AuthorizationVerifier,
) (bool, error) {
	if filename != indicatorV2MigrationFilename {
		return false, nil
	}
	legacy, fresh, err := inspector.indicatorV2SchemaState(ctx)
	if err != nil {
		return false, &indicatorV2GuardError{
			Code:    "INDICATOR_V2_SCHEMA_INSPECTION_FAILED",
			Message: err.Error(),
		}
	}
	if !legacy {
		if !fresh {
			return false, &indicatorV2GuardError{
				Code:    "INDICATOR_V2_SCHEMA_INVALID",
				Message: "neither legacy indicator V1 nor complete V2 schema was found",
			}
		}
		return false, nil
	}
	switch strings.TrimSpace(options.Mode) {
	case "":
		return false, &indicatorV2GuardError{
			Code:    "INDICATOR_V2_CUTOVER_AUTH_REQUIRED",
			Message: "legacy values_json tables require explicit acceptance ownership or a matching cutover seal",
		}
	case "acceptance":
		if err := verifier.verifyAcceptanceOwner(
			ctx,
			inspector,
			database,
			options.AcceptanceOwnerFile,
		); err != nil {
			return false, &indicatorV2GuardError{
				Code:    "INDICATOR_V2_ACCEPTANCE_OWNERSHIP_INVALID",
				Message: err.Error(),
			}
		}
		return true, nil
	case "cutover":
		if err := verifier.verifyCutoverSeal(
			options.PrecutoverSealFile,
			options.CurrentSHAsFile,
		); err != nil {
			return false, &indicatorV2GuardError{
				Code:    "INDICATOR_V2_CUTOVER_SEAL_MISMATCH",
				Message: err.Error(),
			}
		}
		return true, nil
	default:
		return false, &indicatorV2GuardError{
			Code:    "INDICATOR_V2_CUTOVER_MODE_INVALID",
			Message: "unknown destructive mode",
		}
	}
}
