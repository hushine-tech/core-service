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
