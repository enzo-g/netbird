package peer

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"net"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
	"golang.org/x/net/icmp"
	"golang.org/x/net/ipv4"
)

const (
	ewmaAlpha              = 0.3
	maxConsecutiveFailures  = 5
	failureLatencyThreshold = 3 // after 3 failures, set latency to 999ms
	failureLatency          = 999 * time.Millisecond
	icmpTimeout             = 5 * time.Second
)

// LatencyProber performs continuous ICMP latency probing to a peer's WireGuard IP.
// It uses EWMA smoothing and reports results via the Status recorder.
type LatencyProber struct {
	peerKey        string
	targetIP       string
	statusRecorder *Status
	interval       time.Duration
	log            *log.Entry
	icmpID         int

	mu                  sync.Mutex
	smoothedLatency     time.Duration
	consecutiveFailures int
	inFailureState      bool // tracks whether EWMA was polluted by failure sentinel
	seq                 int
}

// NewLatencyProber creates a new latency prober for the given peer with the default interval.
func NewLatencyProber(peerKey string, targetIP string, statusRecorder *Status, logger *log.Entry) *LatencyProber {
	return newLatencyProber(peerKey, targetIP, statusRecorder, logger, latencyProbeInterval())
}

func newLatencyProber(peerKey string, targetIP string, statusRecorder *Status, logger *log.Entry, interval time.Duration) *LatencyProber {
	return &LatencyProber{
		peerKey:        peerKey,
		targetIP:       targetIP,
		statusRecorder: statusRecorder,
		interval:       interval,
		log:            logger,
		icmpID:         randomICMPID(),
	}
}

// randomICMPID generates a random 16-bit ICMP Echo identifier.
func randomICMPID() int {
	var b [2]byte
	if _, err := rand.Read(b[:]); err != nil {
		// fallback to time-based if crypto/rand fails
		return int(time.Now().UnixNano() & 0xffff)
	}
	return int(binary.BigEndian.Uint16(b[:]))
}

// Start begins the probing loop. It blocks until the context is cancelled.
func (p *LatencyProber) Start(ctx context.Context) {
	if p.interval <= 0 {
		p.log.Debugf("latency probing disabled for peer %s", p.peerKey)
		return
	}

	p.log.Infof("starting latency probing to %s every %s", p.targetIP, p.interval)

	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			p.log.Debugf("stopping latency probing for peer %s", p.peerKey)
			return
		case <-ticker.C:
			if p.shouldStop() {
				p.log.Warnf("stopping latency probing for peer %s after %d consecutive failures", p.peerKey, maxConsecutiveFailures)
				return
			}
			p.probe(ctx)
		}
	}
}

func (p *LatencyProber) shouldStop() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.consecutiveFailures >= maxConsecutiveFailures
}

func (p *LatencyProber) probe(ctx context.Context) {
	latency, err := p.sendICMPPing(ctx)
	if err != nil {
		p.handleFailure(err)
		return
	}

	p.handleSuccess(latency)
}

func (p *LatencyProber) handleSuccess(latency time.Duration) {
	p.mu.Lock()
	p.consecutiveFailures = 0

	// Reset EWMA on first measurement or after failure recovery
	// to avoid prolonged pollution from the 999ms failure sentinel
	if p.smoothedLatency == 0 || p.inFailureState {
		p.smoothedLatency = latency
		p.inFailureState = false
	} else {
		// EWMA: newLatency = alpha * sample + (1 - alpha) * previous
		p.smoothedLatency = time.Duration(
			ewmaAlpha*float64(latency) + (1-ewmaAlpha)*float64(p.smoothedLatency),
		)
	}
	smoothed := p.smoothedLatency
	p.mu.Unlock()

	if err := p.statusRecorder.UpdateLatency(p.peerKey, smoothed); err != nil {
		p.log.Debugf("failed to update latency for peer %s: %v", p.peerKey, err)
	}
}

func (p *LatencyProber) handleFailure(err error) {
	p.mu.Lock()
	p.consecutiveFailures++
	failures := p.consecutiveFailures
	if failures >= failureLatencyThreshold {
		p.inFailureState = true
	}
	p.mu.Unlock()

	p.log.Debugf("latency probe failed for peer %s (attempt %d/%d): %v", p.peerKey, failures, maxConsecutiveFailures, err)

	if failures >= failureLatencyThreshold {
		if err := p.statusRecorder.UpdateLatency(p.peerKey, failureLatency); err != nil {
			p.log.Debugf("failed to update failure latency for peer %s: %v", p.peerKey, err)
		}
	}
}

func (p *LatencyProber) nextSeq() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seq++
	return p.seq & 0xffff
}

func (p *LatencyProber) sendICMPPing(ctx context.Context) (time.Duration, error) {
	conn, err := icmp.ListenPacket("udp4", "")
	if err != nil {
		return 0, fmt.Errorf("listen ICMP: %w", err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			p.log.Tracef("failed to close ICMP conn: %v", err)
		}
	}()

	// Set deadline that respects both ICMP timeout and context cancellation
	deadline := time.Now().Add(icmpTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := conn.SetDeadline(deadline); err != nil {
		return 0, fmt.Errorf("set deadline: %w", err)
	}

	dst := &net.UDPAddr{IP: net.ParseIP(p.targetIP)}
	seq := p.nextSeq()

	msg := &icmp.Message{
		Type: ipv4.ICMPTypeEcho,
		Code: 0,
		Body: &icmp.Echo{
			ID:   p.icmpID,
			Seq:  seq,
			Data: make([]byte, 8), // minimal payload, no branded string
		},
	}

	msgBytes, err := msg.Marshal(nil)
	if err != nil {
		return 0, fmt.Errorf("marshal ICMP: %w", err)
	}

	start := time.Now()

	if _, err := conn.WriteTo(msgBytes, dst); err != nil {
		return 0, fmt.Errorf("write ICMP: %w", err)
	}

	reply := make([]byte, 1500)

	for {
		n, _, err := conn.ReadFrom(reply)
		if err != nil {
			return 0, fmt.Errorf("read ICMP reply: %w", err)
		}

		elapsed := time.Since(start)

		parsedMsg, err := icmp.ParseMessage(1, reply[:n]) // protocol number 1 = ICMP
		if err != nil {
			return 0, fmt.Errorf("parse ICMP reply: %w", err)
		}

		if parsedMsg.Type != ipv4.ICMPTypeEchoReply {
			continue // ignore non-echo-reply messages
		}

		// Validate that this reply matches our request
		echo, ok := parsedMsg.Body.(*icmp.Echo)
		if !ok {
			continue
		}
		if echo.ID != p.icmpID || echo.Seq != seq {
			continue // not our reply, keep reading
		}

		return elapsed, nil
	}
}

// SmoothedLatency returns the current EWMA-smoothed latency.
func (p *LatencyProber) SmoothedLatency() time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.smoothedLatency
}
