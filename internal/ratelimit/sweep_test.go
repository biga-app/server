package ratelimit

import (
	"context"
	"strconv"
	"testing"
	"time"
)

func fill(m *Memory, n int) {
	for i := range n {
		m.Allow(context.Background(), "client-"+strconv.Itoa(i), 100, time.Minute)
	}
}

func TestMemoryDropsExpiredWindows(t *testing.T) {
	now := time.Now()
	m := NewMemory()
	m.now = func() time.Time { return now }
	fill(m, pruneThreshold*3)
	now = now.Add(2 * time.Minute)
	for i := range pruneThreshold * 3 {
		m.Allow(t.Context(), "later-"+strconv.Itoa(i), 100, time.Minute)
	}
	if got := len(m.windows); got > pruneThreshold*4 {
		t.Errorf("%d windows kept, so expired ones pile up", got)
	}
}

func BenchmarkMemoryAllowWithManyClients(b *testing.B) {
	m := NewMemory()
	fill(m, pruneThreshold*2)
	b.ResetTimer()
	for b.Loop() {
		m.Allow(b.Context(), "client-1", 100, time.Minute)
	}
}
