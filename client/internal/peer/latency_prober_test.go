package peer

import (
	"testing"
	"time"
)

func TestLatencyProber_EWMA(t *testing.T) {
	prober := &LatencyProber{}

	// First sample: smoothed = sample (no prior history)
	prober.handleSuccessEWMA(100 * time.Millisecond)
	if prober.smoothedLatency != 100*time.Millisecond {
		t.Fatalf("expected 100ms, got %v", prober.smoothedLatency)
	}

	// Second sample: EWMA = 0.3 * 200 + 0.7 * 100 = 130ms
	prober.handleSuccessEWMA(200 * time.Millisecond)
	expected := time.Duration(0.3*float64(200*time.Millisecond) + 0.7*float64(100*time.Millisecond))
	if prober.smoothedLatency != expected {
		t.Fatalf("expected %v, got %v", expected, prober.smoothedLatency)
	}

	// Third sample: EWMA = 0.3 * 50 + 0.7 * 130 = 106ms
	prober.handleSuccessEWMA(50 * time.Millisecond)
	expected = time.Duration(0.3*float64(50*time.Millisecond) + 0.7*float64(expected))
	if prober.smoothedLatency != expected {
		t.Fatalf("expected %v, got %v", expected, prober.smoothedLatency)
	}
}

func TestLatencyProber_EWMAResetAfterFailure(t *testing.T) {
	prober := &LatencyProber{}

	// Establish baseline
	prober.handleSuccessEWMA(50 * time.Millisecond)
	if prober.smoothedLatency != 50*time.Millisecond {
		t.Fatalf("expected 50ms, got %v", prober.smoothedLatency)
	}

	// Simulate failure state (3+ failures set inFailureState)
	prober.mu.Lock()
	prober.consecutiveFailures = failureLatencyThreshold
	prober.inFailureState = true
	prober.smoothedLatency = failureLatency // 999ms from failure sentinel
	prober.mu.Unlock()

	// Recovery: should reset EWMA to actual measurement, not blend with 999ms
	prober.handleSuccessEWMA(60 * time.Millisecond)
	if prober.smoothedLatency != 60*time.Millisecond {
		t.Fatalf("expected EWMA reset to 60ms after failure recovery, got %v", prober.smoothedLatency)
	}

	// Subsequent probe should use normal EWMA blending
	prober.handleSuccessEWMA(80 * time.Millisecond)
	expected := time.Duration(0.3*float64(80*time.Millisecond) + 0.7*float64(60*time.Millisecond))
	if prober.smoothedLatency != expected {
		t.Fatalf("expected %v after normal EWMA, got %v", expected, prober.smoothedLatency)
	}
}

// handleSuccessEWMA is a test helper that applies EWMA without status recorder
func (p *LatencyProber) handleSuccessEWMA(latency time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.consecutiveFailures = 0

	if p.smoothedLatency == 0 || p.inFailureState {
		p.smoothedLatency = latency
		p.inFailureState = false
	} else {
		p.smoothedLatency = time.Duration(
			ewmaAlpha*float64(latency) + (1-ewmaAlpha)*float64(p.smoothedLatency),
		)
	}
}

func TestLatencyProber_FailureCounting(t *testing.T) {
	prober := &LatencyProber{}

	// Simulate failures
	for i := 0; i < maxConsecutiveFailures-1; i++ {
		prober.mu.Lock()
		prober.consecutiveFailures++
		prober.mu.Unlock()
	}

	if prober.shouldStop() {
		t.Fatal("should not stop before max failures")
	}

	prober.mu.Lock()
	prober.consecutiveFailures++
	prober.mu.Unlock()

	if !prober.shouldStop() {
		t.Fatal("should stop at max failures")
	}

	// Reset on success
	prober.handleSuccessEWMA(50 * time.Millisecond)
	if prober.shouldStop() {
		t.Fatal("should not stop after successful probe")
	}
}

func TestShouldNotifyLatencyChange(t *testing.T) {
	tests := []struct {
		name     string
		old      time.Duration
		new      time.Duration
		expected bool
	}{
		{
			name:     "zero old latency always notifies",
			old:      0,
			new:      50 * time.Millisecond,
			expected: true,
		},
		{
			name:     "small absolute change below threshold",
			old:      100 * time.Millisecond,
			new:      105 * time.Millisecond,
			expected: false,
		},
		{
			name:     "large absolute change above threshold",
			old:      100 * time.Millisecond,
			new:      120 * time.Millisecond,
			expected: true,
		},
		{
			name:     "20% relative change exactly is below threshold",
			old:      50 * time.Millisecond,
			new:      40 * time.Millisecond,
			expected: false,
		},
		{
			name:     "over 20% relative change triggers notification",
			old:      50 * time.Millisecond,
			new:      39 * time.Millisecond,
			expected: true,
		},
		{
			name:     "small relative change on small latency",
			old:      10 * time.Millisecond,
			new:      9 * time.Millisecond,
			expected: false,
		},
		{
			name:     "large relative change on small latency",
			old:      10 * time.Millisecond,
			new:      7 * time.Millisecond,
			expected: true,
		},
		{
			name:     "same latency",
			old:      100 * time.Millisecond,
			new:      100 * time.Millisecond,
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := shouldNotifyLatencyChange(tt.old, tt.new)
			if result != tt.expected {
				t.Errorf("shouldNotifyLatencyChange(%v, %v) = %v, want %v", tt.old, tt.new, result, tt.expected)
			}
		})
	}
}

func TestLatencyProbeInterval(t *testing.T) {
	// Default
	t.Setenv(EnvKeyNBLatencyProbeInterval, "")
	if got := latencyProbeInterval(); got != DefaultLatencyProbeInterval {
		t.Errorf("expected default %v, got %v", DefaultLatencyProbeInterval, got)
	}

	// Disabled
	t.Setenv(EnvKeyNBLatencyProbeInterval, "0")
	if got := latencyProbeInterval(); got != 0 {
		t.Errorf("expected 0 (disabled), got %v", got)
	}

	// Custom valid
	t.Setenv(EnvKeyNBLatencyProbeInterval, "15s")
	if got := latencyProbeInterval(); got != 15*time.Second {
		t.Errorf("expected 15s, got %v", got)
	}

	// Below minimum clamped
	t.Setenv(EnvKeyNBLatencyProbeInterval, "1s")
	if got := latencyProbeInterval(); got != MinLatencyProbeInterval {
		t.Errorf("expected minimum %v, got %v", MinLatencyProbeInterval, got)
	}

	// Invalid falls back to default
	t.Setenv(EnvKeyNBLatencyProbeInterval, "garbage")
	if got := latencyProbeInterval(); got != DefaultLatencyProbeInterval {
		t.Errorf("expected default %v for invalid input, got %v", DefaultLatencyProbeInterval, got)
	}

	// Negative falls back to default
	t.Setenv(EnvKeyNBLatencyProbeInterval, "-5s")
	if got := latencyProbeInterval(); got != DefaultLatencyProbeInterval {
		t.Errorf("expected default %v for negative input, got %v", DefaultLatencyProbeInterval, got)
	}
}
