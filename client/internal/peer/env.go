package peer

import (
	"os"
	"runtime"
	"strings"
	"time"
)

const (
	EnvKeyNBForceRelay           = "NB_FORCE_RELAY"
	EnvKeyNBLatencyProbeInterval = "NB_LATENCY_PROBE_INTERVAL"

	DefaultLatencyProbeInterval = 30 * time.Second
	MinLatencyProbeInterval     = 5 * time.Second
)

func isForceRelayed() bool {
	if runtime.GOOS == "js" {
		return true
	}
	return strings.EqualFold(os.Getenv(EnvKeyNBForceRelay), "true")
}

// latencyProbeInterval returns the configured latency probe interval.
// Returns 0 to disable probing. Defaults to 30s. Minimum is 5s.
func latencyProbeInterval() time.Duration {
	val := os.Getenv(EnvKeyNBLatencyProbeInterval)
	if val == "" {
		return DefaultLatencyProbeInterval
	}
	if val == "0" {
		return 0
	}
	d, err := time.ParseDuration(val)
	if err != nil || d < 0 {
		return DefaultLatencyProbeInterval
	}
	if d > 0 && d < MinLatencyProbeInterval {
		return MinLatencyProbeInterval
	}
	return d
}
