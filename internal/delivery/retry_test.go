package delivery

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestBackoffDuration(t *testing.T) {
	tests := []struct {
		attempt  int
		expected time.Duration
	}{
		{1, 10 * time.Second},
		{2, 30 * time.Second},
		{3, 1 * time.Minute},
		{4, 5 * time.Minute},
		{5, 15 * time.Minute},
		{6, 1 * time.Hour},
	}

	for _, tc := range tests {
		t.Run("", func(t *testing.T) {
			got := BackoffDuration(tc.attempt)
			assert.Equal(t, tc.expected, got)
		})
	}
}

func TestBackoffDuration_ClampAtMax(t *testing.T) {
	d := BackoffDuration(100)
	assert.Equal(t, 1*time.Hour, d)
}

func TestBackoffDuration_ZeroAttempt(t *testing.T) {
	d := BackoffDuration(0)
	assert.Equal(t, 10*time.Second, d)
}

func TestComputeNextRetry_InFuture(t *testing.T) {
	for attempt := 1; attempt <= 6; attempt++ {
		next := ComputeNextRetry(attempt)
		assert.True(t, next.After(time.Now()), "retry time should be in the future for attempt %d", attempt)
	}
}

func TestComputeNextRetry_IncreasingBackoff(t *testing.T) {
	prev := time.Now()
	for attempt := 1; attempt <= 5; attempt++ {
		next := ComputeNextRetry(attempt)
		assert.True(t, next.After(prev), "attempt %d should be after attempt %d", attempt+1, attempt)
		prev = next
	}
}

func TestExponentialBackoff(t *testing.T) {
	base := 1 * time.Second
	maxBackoff := 1 * time.Minute

	d0 := ExponentialBackoff(0, base, maxBackoff)
	d5 := ExponentialBackoff(5, base, maxBackoff)
	d20 := ExponentialBackoff(20, base, maxBackoff)

	assert.Greater(t, d5, d0)
	assert.LessOrEqual(t, int64(d20), int64(maxBackoff*12/10)) // max + up to 20% jitter
}
