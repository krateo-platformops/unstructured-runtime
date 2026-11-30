package controller

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/krateo-platformops/plumbing/kubeutil/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/logging"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// #136: an Event message over the apiserver's 1024 bytes is refused (400) and lost with no retry.
// recordEvent clamps it before either recorder sees it.

type warnRecord struct {
	msg string
	kv  []any
}

// captureLogger records Warn calls and ignores the rest.
type captureLogger struct {
	logging.Logger
	mu    sync.Mutex
	warns []warnRecord
}

func newCaptureLogger() *captureLogger { return &captureLogger{Logger: logging.NewNopLogger()} }

func (l *captureLogger) Warn(msg string, kv ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.warns = append(l.warns, warnRecord{msg: msg, kv: kv})
}

func (l *captureLogger) WithName(string) logging.Logger   { return l }
func (l *captureLogger) WithValues(...any) logging.Logger { return l }

func (w warnRecord) value(key string) any {
	for i := 0; i+1 < len(w.kv); i += 2 {
		if w.kv[i] == key {
			return w.kv[i+1]
		}
	}
	return nil
}

func clampTestController() (*Controller, *mockEventRecorder, *mockEventRecorder, *captureLogger) {
	rec, throttled, lg := &mockEventRecorder{}, &mockEventRecorder{}, newCaptureLogger()
	return &Controller{recorder: rec, throttledRecorder: throttled, logger: lg}, rec, throttled, lg
}

func clampTestObject() *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion("test.example.org/v1")
	u.SetKind("Test")
	u.SetNamespace("ns")
	u.SetName("obj")
	return u
}

// sent runs msg through recordEvent as a Warning (throttled recorder) and returns what it received.
func sent(t *testing.T, msg string) (string, *captureLogger) {
	t.Helper()
	c, rec, throttled, lg := clampTestController()
	c.recordEvent(clampTestObject(), event.Warning(reasonCannotInitialize, actionProcessEvent, fmt.Errorf("%s", msg)))
	require.Len(t, throttled.events, 1, "a Warning goes to the throttled recorder")
	require.Empty(t, rec.events, "and not to the plain one")
	return throttled.events[0].Message, lg
}

func TestRecordEvent_ClampBoundaries(t *testing.T) {
	const limit = maxEventMessageBytes
	require.Equal(t, 1024, limit, "the apiserver's NoteLengthLimit; a change here must be a deliberate one")

	for _, tc := range []struct {
		name string
		n    int
		cut  bool
	}{
		{"limit-1", limit - 1, false},
		{"limit", limit, false},
		{"limit+1", limit + 1, true},
		{"5000", 5000, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Distinct bytes, so a head kept from the wrong end or in the wrong order is caught.
			var b strings.Builder
			for i := 0; b.Len() < tc.n; i++ {
				fmt.Fprintf(&b, "%d,", i)
			}
			msg := b.String()[:tc.n]
			got, lg := sent(t, msg)
			require.LessOrEqual(t, len(got), limit)
			if !tc.cut {
				require.Equal(t, msg, got, "a message that fits must arrive untouched")
				require.Empty(t, lg.warns, "nothing is clamped, so nothing is logged")
				return
			}
			marker := fmt.Sprintf(eventTruncationMarkerFormat, 0)
			idx := strings.LastIndex(got, " … [truncated ")
			require.GreaterOrEqual(t, idx, 0, "the marker must end the message, got %q", got[max(0, len(got)-60):])
			head := got[:idx]
			require.True(t, strings.HasPrefix(msg, head), "the head kept must be the START of the message")
			require.Equal(t, fmt.Sprintf(eventTruncationMarkerFormat, len(msg)-len(head)), got[idx:],
				"the marker's count must be exactly the bytes cut")
			require.Greater(t, len(got), limit-len(marker)-10, "the clamp must not throw away more than the marker needs")
		})
	}
}

func TestRecordEvent_ClampCutsOnRuneBoundary(t *testing.T) {
	// "é" is 2 bytes and "…" 3: a message of 4-byte runes shifted by 0..3 bytes puts the byte-limit
	// cut point inside a rune for some offset, whatever the marker's length.
	for shift := 0; shift < 4; shift++ {
		t.Run(fmt.Sprintf("shift%d", shift), func(t *testing.T) {
			msg := strings.Repeat("a", shift) + strings.Repeat("😀", 400) // 1600+ bytes
			require.True(t, utf8.ValidString(msg))
			got, _ := sent(t, msg)
			require.LessOrEqual(t, len(got), maxEventMessageBytes)
			require.True(t, utf8.ValidString(got), "a cut inside a rune would leave invalid UTF-8, which the apiserver also refuses")
			idx := strings.LastIndex(got, " … [truncated ")
			head := got[:idx]
			require.True(t, strings.HasPrefix(msg, head))
			require.Equal(t, fmt.Sprintf(eventTruncationMarkerFormat, len(msg)-len(head)), got[idx:])
		})
	}
}

// The #136 shape: the runtime's own prefix plus a consumer's 600-byte cause.
func TestRecordEvent_ClampKeepsTheRuntimePrefix(t *testing.T) {
	prefix := errCreateIncomplete
	cause := strings.Repeat("x", 600)
	msg := prefix + ": " + cause
	require.Greater(t, len(msg), maxEventMessageBytes, "premise: this is the shape that overflowed")

	got, lg := sent(t, msg)
	require.LessOrEqual(t, len(got), maxEventMessageBytes)
	require.True(t, strings.HasPrefix(got, prefix), "the runtime's prefix is the useful part and must survive")
	require.Len(t, lg.warns, 1)
}

func TestRecordEvent_ClampLogsTheFullMessageOnce(t *testing.T) {
	msg := "full-text-marker " + strings.Repeat("y", 3000)
	_, lg := sent(t, msg)
	require.Len(t, lg.warns, 1, "exactly one Warn per clamped event")
	w := lg.warns[0]
	require.Equal(t, msg, w.value("message"), "the FULL message, so nothing is lost")
	require.Equal(t, "Test ns/obj", w.value("object"))
	require.Equal(t, string(reasonCannotInitialize), w.value("reason"))
	require.Equal(t, len(msg), w.value("originalBytes"))
}

// recordEvent has two routes and the clamp sits before the branch, so both are covered. (The plain
// recorder is chosen by the event's Type, Normal; a Warning goes to the throttled one. #141: this
// test used to set Reason to "Normal" to reach the plain route, which encoded the bug that the route
// was chosen by comparing the Reason with the Type constant.)
func TestRecordEvent_ClampCoversBothRoutes(t *testing.T) {
	c, rec, throttled, lg := clampTestController()
	c.recordEvent(clampTestObject(), event.Event{Type: event.TypeNormal, Reason: reasonCreated, Message: strings.Repeat("n", 2000)})
	require.Empty(t, throttled.events)
	require.Len(t, rec.events, 1, "premise: this event takes the plain-recorder route")
	require.LessOrEqual(t, len(rec.events[0].Message), maxEventMessageBytes)
	require.Len(t, lg.warns, 1)
}

// Measurement (c), kept as a test so the figures cannot drift unnoticed: the runtime's own prefixes
// that consumers' causes are appended to.
func TestRecordEvent_PrefixBudgets(t *testing.T) {
	for name, p := range map[string]string{
		"errCreateIncomplete":          errCreateIncomplete,
		"errCreateUnanswerable":        errCreateUnanswerable,
		"errCreatePendingUndetermined": errCreatePendingUndetermined,
		"errGetManaged":                errGetManaged,
		"errUpdateManaged":             errUpdateManaged,
		"errUpdateManagedStatus":       errUpdateManagedStatus,
		"errUpdateManagedAnnotations":  errUpdateManagedAnnotations,
		"errUpdateCriticalAnnotations": errUpdateCriticalAnnotations,
		"errResolveReferences":         errResolveReferences,
		"errCreateOrUpdateSecret":      errCreateOrUpdateSecret,
		"errExternalResourceNotExist":  errExternalResourceNotExist,
		"errReconcileConnect":          errReconcileConnect,
		"errReconcileObserve":          errReconcileObserve,
		"errReconcileCreate":           errReconcileCreate,
		"errReconcileUpdate":           errReconcileUpdate,
		"errReconcileDelete":           errReconcileDelete,
	} {
		t.Logf("%-30s %4d bytes, %4d left for a cause", name, len(p), maxEventMessageBytes-len(p)-2)
		require.Less(t, len(p), maxEventMessageBytes)
	}
	require.Contains(t, errCreateIncomplete, meta.AnnotationKeyExternalCreatePending)
}
