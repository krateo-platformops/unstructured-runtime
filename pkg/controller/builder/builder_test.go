package builder

import (
	"context"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/conditions"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/krateo-platformops/unstructured-runtime/pkg/metrics/server"
	"github.com/krateo-platformops/unstructured-runtime/pkg/pluralizer"
	"github.com/krateo-platformops/unstructured-runtime/pkg/workqueue"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

func TestDefaultOptions(t *testing.T) {
	o := defaultOptions()

	// Basic sanity checks for defaults
	require.Equal(t, 3*time.Minute, o.resyncInterval)
	require.NotNil(t, o.logger)
	require.NotNil(t, o.pluralizer)
	require.Equal(t, 5, o.maxRetries)
	require.Equal(t, "", o.namespace)
	require.NotNil(t, o.globalRateLimiter)
	require.Equal(t, "0", o.metrics.BindAddress)
}

func TestOptionSetters(t *testing.T) {
	o := defaultOptions()

	// WithPluralizer
	p := pluralizer.New()
	WithPluralizer(p)(&o)
	require.Same(t, p, o.pluralizer)

	// WithNamespace
	WithNamespace("myns")(&o)
	require.Equal(t, "myns", o.namespace)

	// WithResyncInterval
	WithResyncInterval(42 * time.Second)(&o)
	require.Equal(t, 42*time.Second, o.resyncInterval)

	// WithExternalCreateRecoveryGracePeriod (#137): unset is 0, which the controller resolves to 2m.
	require.Zero(t, o.externalCreateRecoveryGracePeriod)
	WithExternalCreateRecoveryGracePeriod(30 * time.Minute)(&o)
	require.Equal(t, 30*time.Minute, o.externalCreateRecoveryGracePeriod)

	// WithCreateOutcomeUnresolvedAfter (#140): unset is 0, which the controller resolves to 15m.
	require.Zero(t, o.createOutcomeUnresolvedAfter)
	WithCreateOutcomeUnresolvedAfter(40 * time.Minute)(&o)
	require.Equal(t, 40*time.Minute, o.createOutcomeUnresolvedAfter)
	// WithPostWriteObserveAfter (#155): unset is 0, which the controller resolves to 5s.
	require.Zero(t, o.postWriteObserveAfter)
	WithPostWriteObserveAfter(20 * time.Second)(&o)
	require.Equal(t, 20*time.Second, o.postWriteObserveAfter)

	// WithMaxRetries
	WithMaxRetries(10)(&o)
	require.Equal(t, 10, o.maxRetries)

	so := server.Options{BindAddress: ":9090"}
	// WithMetrics
	WithMetrics(so)(&o)
	require.Equal(t, so, o.metrics)

	// WithWatchAnnotations with a map
	anns := event.NewAnnotationEvents(event.AnnotationEvent{
		EventType:  event.Delete,
		OnAction:   event.OnAny,
		Annotation: "my-annotation",
	})
	WithWatchAnnotations(anns...)(&o)
	require.True(t, o.watchAnnotations.HasAnnotation("my-annotation"))

	WithActionEvent(event.CRCreated, event.Update)(&o)
	require.Equal(t, event.Update, o.actionsEvent.GetEventType(event.CRCreated))

	// WithTracerProvider; unset means the process default.
	require.Nil(t, defaultOptions().tracerProvider)
	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	WithTracerProvider(tp)(&o)
	require.Same(t, tp, o.tracerProvider)
}

func TestConfigurationValidate(t *testing.T) {
	// 1) missing Config
	c1 := Configuration{
		Config:       nil,
		GVR:          schema.GroupVersionResource{Group: "g", Version: "v", Resource: "r"},
		ProviderName: "p",
	}
	require.Error(t, c1.validate())

	// 2) missing GVR fields
	c2 := Configuration{
		Config:       &rest.Config{},
		GVR:          schema.GroupVersionResource{},
		ProviderName: "p",
	}
	require.Error(t, c2.validate())

	// 3) missing ProviderName
	c3 := Configuration{
		Config:       &rest.Config{},
		GVR:          schema.GroupVersionResource{Group: "g", Version: "v", Resource: "r"},
		ProviderName: "",
	}
	require.Error(t, c3.validate())

	// 4) valid configuration
	c4 := Configuration{
		Config:       &rest.Config{},
		GVR:          schema.GroupVersionResource{Group: "g", Version: "v", Resource: "r"},
		ProviderName: "p",
	}
	require.NoError(t, c4.validate())
}

func TestNew_ReturnsError_OnInvalidConfiguration(t *testing.T) {
	// Passing an invalid configuration (nil Config) should return an error early.
	_, err := Build(context.Background(), Configuration{
		Config:       nil,
		GVR:          schema.GroupVersionResource{Group: "g", Version: "v", Resource: "r"},
		ProviderName: "p",
	})
	require.Error(t, err)
}

func TestNew_ReturnsController(t *testing.T) {
	// Passing a valid configuration should return a controller instance.
	c, err := Build(context.Background(), Configuration{
		Config:       &rest.Config{},
		GVR:          schema.GroupVersionResource{Group: "g", Version: "v", Resource: "r"},
		ProviderName: "p",
	},
		WithNamespace("myns"),
		WithResyncInterval(42*time.Second),
		WithMaxRetries(10),
		WithMetrics(server.Options{BindAddress: ":9090"}),
		WithPluralizer(pluralizer.New()),
		WithGlobalRateLimiter(workqueue.NewExponentialTimedFailureRateLimiter[any](2*time.Second, 1*time.Minute)),
	)
	require.NoError(t, err)
	require.NotNil(t, c)
}

// #110 D6: both policy annotations are watched by default (Observe on any change), so an
// annotation-only edit is reconciled at once instead of at the next resync. The existing defaults
// stay. CONTROL: an annotation nobody watches is not in the set, so the assertion can fail.
func TestDefaultOptions_WatchThePolicyAnnotations(t *testing.T) {
	o := defaultOptions()
	for _, a := range []string{
		meta.AnnotationKeyManagementPolicy,
		meta.AnnotationKeyDeletionPolicy,
		meta.AnnotationKeyReconciliationPaused,
		meta.AnnotationKeyExternalCreatePending,
	} {
		require.True(t, o.watchAnnotations.HasAnnotation(a), "default watch set lacks %s", a)
	}
	for _, ev := range o.watchAnnotations {
		if ev.Annotation == meta.AnnotationKeyManagementPolicy || ev.Annotation == meta.AnnotationKeyDeletionPolicy {
			require.Equal(t, event.Observe, ev.EventType, "%s must queue an Observe pass", ev.Annotation)
			require.Equal(t, event.OnAny, ev.OnAction, "%s must react to set, change and removal", ev.Annotation)
		}
	}
	require.False(t, o.watchAnnotations.HasAnnotation("example.org/not-watched"), "control: an unwatched annotation reads as watched")
}

// WithOwnershipTimings reaches the Lease's Ownership in either order with WithOwnership: an invalid set
// is refused by Build, naming the three values applied. CONTROLS: the same set without WithOwnership
// builds (no Lease, nothing to time), and a valid set builds.
func TestWithOwnershipTimings(t *testing.T) {
	conf := Configuration{Config: &rest.Config{}, GVR: schema.GroupVersionResource{Group: "g", Version: "v", Resource: "r"}, ProviderName: "p"}
	own := WithOwnership("krateo-system", "v.r.g", "pod-a")
	bad := WithOwnershipTimings(10*time.Second, 10*time.Second, 3*time.Second)
	for name, opts := range map[string][]FuncOption{"timings after": {own, bad}, "timings before": {bad, own}} {
		_, err := Build(context.Background(), conf, opts...)
		require.ErrorContains(t, err, "leaseDuration=10s renewDeadline=10s retryPeriod=3s", name)
		require.ErrorContains(t, err, "leaseDuration must be greater than renewDeadline", name)
	}
	_, err := Build(context.Background(), conf, bad)
	require.NoError(t, err, "control: timings without a Lease")
	_, err = Build(context.Background(), conf, own, WithOwnershipTimings(30*time.Second, 20*time.Second, 5*time.Second))
	require.NoError(t, err, "control: a valid set")

	o := defaultOptions()
	require.Nil(t, o.ownershipTimings)
	WithOwnershipTimings(30*time.Second, 20*time.Second, 5*time.Second)(&o)
	require.Equal(t, &ownershipTimings{30 * time.Second, 20 * time.Second, 5 * time.Second}, o.ownershipTimings)
}

// Every judged annotation (plumbing conditions.JudgedAnnotations) is in the builder's default watch set,
// and WithWatchAnnotations still adds to it. The events themselves are driven through the real UpdateFunc
// in pkg/controller (TestWatchSet_*).
func TestDefaultOptions_WatchEveryJudgedAnnotation(t *testing.T) {
	o := defaultOptions()
	for _, j := range conditions.JudgedAnnotations() {
		require.True(t, o.watchAnnotations.HasAnnotation(j.Key), "%s is judged but not watched", j.Key)
	}

	WithWatchAnnotations(event.AnnotationEvent{EventType: event.Update, Annotation: "example.org/extra", OnAction: event.OnChange})(&o)
	require.True(t, o.watchAnnotations.HasAnnotation("example.org/extra"))
	require.True(t, o.watchAnnotations.HasAnnotation(meta.AnnotationKeyExternalCreatePending))
}
