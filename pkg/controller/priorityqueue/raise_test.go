package priorityqueue

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRaise_MovesAQueuedItemToTheEndOfItsNewRow(t *testing.T) {
	q, metrics := newQueue()
	defer q.ShutDown()
	q.AddWithOpts(AddOpts{Priority: -1}, "a", "b")
	q.AddWithOpts(AddOpts{Priority: 1}, "c")
	require.True(t, q.Raise("b", 1))
	require.True(t, q.Raise("b", 0), "a lower priority changes nothing")
	metrics.mu.Lock()
	require.Equal(t, map[int]int{-1: 1, 1: 2}, metrics.depth["test"])
	metrics.mu.Unlock()
	for _, want := range []string{"c", "b", "a"} {
		got, _, _ := q.GetWithPriority()
		require.Equal(t, want, got)
	}
}

func TestRaise_KeepsTheDelayAndNeverAdds(t *testing.T) {
	q, _ := newQueue()
	defer q.ShutDown()
	require.False(t, q.Raise("a", 1))
	q.AddWithOpts(AddOpts{After: 200 * time.Millisecond}, "a")
	require.True(t, q.Raise("a", 1))
	require.Zero(t, q.Len())
	start := time.Now()
	_, priority, _ := q.GetWithPriority()
	require.Equal(t, 1, priority)
	require.Greater(t, time.Since(start), 100*time.Millisecond)
	require.False(t, q.Raise("a", 2), "an item that was handed out is not queued")
	require.Zero(t, q.Len())
}

func TestTakeDelayed_TakesOnlyWhatWaitsForItsTime(t *testing.T) {
	q, metrics := newQueue()
	defer q.ShutDown()
	require.False(t, q.TakeDelayed("a"))
	q.AddWithOpts(AddOpts{}, "a")
	require.False(t, q.TakeDelayed("a"), "a is in the row")
	q.AddWithOpts(AddOpts{After: 50 * time.Millisecond}, "b")
	require.True(t, q.TakeDelayed("b"))
	require.False(t, q.TakeDelayed("b"))
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, 1, q.Len(), "b came back")
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	require.Equal(t, map[int]int{0: 1}, metrics.depth["test"])
}
