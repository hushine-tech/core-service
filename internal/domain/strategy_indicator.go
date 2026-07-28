package domain

type StrategyIndicatorDefinition struct {
	SessionID    string
	StrategyID   int64
	StreamKey    string
	IndicatorKey string
	Name         string
	Type         string
	Pane         string
	Color        string
	Unit         string
	Description  string
	ConfigJSON   string
}

type StrategyIndicatorChunk struct {
	SessionID    string
	StreamKey    string
	IndicatorKey string
	ChunkIndex   int
	StartTimeMS  int64
	EndTimeMS    int64
	IntervalMS   int64
	Count        int
	ValuesJSON   string
	Finalized    bool
}

type StrategyIndicatorDefinitionV2 struct {
	SessionID       string
	StrategyID      int64
	StreamKey       string
	IndicatorKey    string
	Name            string
	Type            string
	Pane            string
	Color           string
	Unit            string
	Description     string
	ConfigJSON      string
	ProtocolVersion uint32
}

type StrategyIndicatorMarkerV2 struct {
	Sequence uint64   `json:"sequence"`
	Offset   uint32   `json:"offset"`
	TimeMS   int64    `json:"time_ms"`
	Text     string   `json:"text"`
	Price    *float64 `json:"price,omitempty"`
	Color    string   `json:"color"`
	Position string   `json:"position"`
	Shape    string   `json:"shape"`
}

type StrategyIndicatorChunkV2 struct {
	SessionID       string
	StreamKey       string
	IndicatorKey    string
	ChunkIndex      uint32
	StartSequence   uint64
	EndSequence     uint64
	StartTimeMS     int64
	EndTimeMS       int64
	IntervalMS      int64
	Count           uint32
	TimesMS         []int64
	ScalarValues    []*float64
	Markers         []StrategyIndicatorMarkerV2
	Revision        uint64
	Finalized       bool
	ProtocolVersion uint32
}

type StrategyIndicatorChunkFinalizationV2 struct {
	StreamKey        string
	IndicatorKey     string
	ChunkIndex       uint32
	ExpectedRevision uint64
}
