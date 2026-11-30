package controller

import (
	"errors"
	"testing"

	"github.com/krateo-platformops/plumbing/kubeutil/event"
	"github.com/stretchr/testify/require"
)

// #141: recordEvent chooses its recorder by the event's Type. Normal events are published every time
// (the plain recorder); Warnings go through the throttled one. The route was chosen by comparing the
// event's Reason with "Normal", so every real event was throttled.
func TestRecordEvent_RouteIsChosenByType(t *testing.T) {
	t.Run("a Normal event with a real reason reaches the plain recorder", func(t *testing.T) {
		c, rec, throttled, _ := clampTestController()
		ev := event.Normal(reasonCreated, actionCreateEvent, "created")
		require.NotEqual(t, event.Reason(event.TypeNormal), ev.Reason, "premise: a real reason, not the Type constant")

		c.recordEvent(clampTestObject(), ev)

		require.Len(t, rec.events, 1)
		require.Equal(t, reasonCreated, rec.events[0].Reason)
		require.Empty(t, throttled.events, "a Normal event is not throttled")
	})

	t.Run("a Warning reaches the throttled recorder", func(t *testing.T) {
		c, rec, throttled, _ := clampTestController()
		ev := event.Warning(reasonCannotCreate, actionCreateExternalResource, errors.New("boom"))

		c.recordEvent(clampTestObject(), ev)

		require.Len(t, throttled.events, 1)
		require.Equal(t, reasonCannotCreate, throttled.events[0].Reason)
		require.Empty(t, rec.events, "a Warning is not published unthrottled")
	})

	t.Run("a Warning whose Reason is the string Normal is still throttled", func(t *testing.T) {
		c, rec, throttled, _ := clampTestController()
		c.recordEvent(clampTestObject(), event.Event{Type: event.TypeWarning, Reason: event.Reason(event.TypeNormal), Message: "w"})
		require.Len(t, throttled.events, 1)
		require.Empty(t, rec.events)
	})
}
