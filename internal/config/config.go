package config

import "time"

type PipelineConfig struct {
	FlushInterval      time.Duration
	DelayAllowed       time.Duration
	DelayAllowedForced time.Duration
	MatchTTL           time.Duration
	CleanupInterval    time.Duration
}
