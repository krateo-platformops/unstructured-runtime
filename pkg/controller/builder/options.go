package builder

import (
	"github.com/krateo-platformops/unstructured-runtime/pkg/ratelimit"
	"time"

	"github.com/krateo-platformops/unstructured-runtime/pkg/controller"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/logging"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	metricsserver "github.com/krateo-platformops/unstructured-runtime/pkg/metrics/server"
	"github.com/krateo-platformops/unstructured-runtime/pkg/pluralizer"
	"github.com/krateo-platformops/unstructured-runtime/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/time/rate"
	"k8s.io/client-go/util/workqueue"
)

type options struct {
	pluralizer        pluralizer.PluralizerInterface
	namespace         string
	resyncInterval    time.Duration
	logger            logging.Logger
	listWatcher       controller.ListWatcherConfiguration
	globalRateLimiter workqueue.TypedRateLimiter[any]
	metricsRecorder   *telemetry.Metrics
	metrics           metricsserver.Options
	// MaxRetries is the maximum number of retries for a failed reconciliation.
	// If the value is less than or equal to 0, the default value of 5 will be used.
	// If the value is greater than 0, it will be used as the maximum number of retries.
	// After the maximum number of retries is reached, the event will be dropped from the queue.
	// Default: 5
	maxRetries int

	// rateLimitGovernor, when set, slows reconciliation on server-side rate limits. Nil (the
	// default) leaves the controller exactly as it was.
	rateLimitGovernor ratelimit.Governor

	// WachAnnotations is a map of annotations to watch for changes.
	// The key is the annotation name, and the value is the event to trigger.
	// If an annotation is not present, no event will be triggered.
	// If an annotation is present, the corresponding event will be triggered.
	// This is useful for triggering events based on annotations in the resource.
	watchAnnotations ctrlevent.AnnotationEvents

	actionsEvent ctrlevent.ActionsEvent

	// gracefulShutdownTimeout bounds how long the controller keeps running after its context
	// is cancelled (SIGTERM) to let in-flight reconciles finish. nil => controller default (30s);
	// 0 => disabled (abrupt); negative => wait forever. See controller.Options.GracefulShutdownTimeout.
	gracefulShutdownTimeout *time.Duration

	// createOutcomeUnresolvedAfter is controller.Options.CreateOutcomeUnresolvedAfter; 0 => the 15m default.
	createOutcomeUnresolvedAfter time.Duration
	// postWriteObserveAfter is controller.Options.PostWriteObserveAfter; 0 => the 5s default.
	postWriteObserveAfter time.Duration
	// externalCreateRecoveryGracePeriod is controller.Options.ExternalCreateRecoveryGracePeriod; 0 => the 2m default.
	externalCreateRecoveryGracePeriod time.Duration

	// tracerProvider is controller.Options.TracerProvider; nil => the process default.
	tracerProvider trace.TracerProvider

	// spanAttributes is controller.Options.SpanAttributes.
	spanAttributes []attribute.KeyValue

	// ownership is the Lease the controller must hold to reconcile; nil => none. Build fills in
	// its Leases client from the Configuration's rest.Config.
	ownership *controller.Ownership

	// ownershipTimings are the Lease's timings (WithOwnershipTimings), applied to ownership by Build;
	// nil => controller.Ownership's defaults. Kept apart so the two options apply in either order.
	ownershipTimings *ownershipTimings
}

type ownershipTimings struct{ leaseDuration, renewDeadline, retryPeriod time.Duration }

func defaultOptions() options {
	watchAnnotations := ctrlevent.NewAnnotationEvents()
	watchAnnotations.Add(ctrlevent.Observe, meta.AnnotationKeyReconciliationPaused, ctrlevent.OnAny, false)
	watchAnnotations.Add(ctrlevent.Create, meta.AnnotationKeyExternalCreatePending, ctrlevent.OnDelete, false)
	// #110 D6 (Diego, 2026-11-18: react at once): an edit of either policy annotation is an
	// annotation-only update, which UpdateFunc ignores unless the annotation is watched (no spec diff),
	// so a new policy used to take effect only at the next resync. Observe on any change applies it
	// now; anything already queued is still checked by the dispatch gate in processItem.
	watchAnnotations.Add(ctrlevent.Observe, meta.AnnotationKeyManagementPolicy, ctrlevent.OnAny, false)
	watchAnnotations.Add(ctrlevent.Observe, meta.AnnotationKeyDeletionPolicy, ctrlevent.OnAny, false)

	return options{
		resyncInterval: 3 * time.Minute,
		logger:         logging.NewNopLogger(),
		pluralizer:     pluralizer.New(),
		listWatcher:    controller.ListWatcherConfiguration{},
		metrics: metricsserver.Options{
			BindAddress: "0",
		},
		maxRetries:       5,
		watchAnnotations: watchAnnotations,
		namespace:        "",
		globalRateLimiter: workqueue.NewTypedMaxOfRateLimiter(
			workqueue.NewTypedItemExponentialFailureRateLimiter[any](3*time.Second, 180*time.Second),
			// 10 qps, 100 bucket size.  This is only for retry speed and its only the overall factor (not per item)
			&workqueue.TypedBucketRateLimiter[any]{Limiter: rate.NewLimiter(rate.Limit(10), 100)},
		),
		actionsEvent: ctrlevent.NewDefaultActionsEvent(),
	}
}

func WithPluralizer(p pluralizer.PluralizerInterface) func(o *options) {
	return func(o *options) {
		o.pluralizer = p
	}
}

func WithNamespace(ns string) func(o *options) {
	return func(o *options) {
		o.namespace = ns
	}
}

// WithGracefulShutdownTimeout sets the drain window after context cancellation (SIGTERM) during
// which in-flight reconciles are allowed to finish before the process exits. It must be set below
// the pod's terminationGracePeriodSeconds. A value of 0 disables the drain (abrupt shutdown); a
// negative value waits indefinitely. Unset => the controller default (30s).
func WithGracefulShutdownTimeout(d time.Duration) func(o *options) {
	return func(o *options) {
		o.gracefulShutdownTimeout = &d
	}
}

// WithExternalCreateRecoveryGracePeriod sets the confirm-the-negative window of incomplete-create
// recovery (#137). 0 or unset => the 2m default; negative or above 24h makes Build fail. See
// controller.Options.ExternalCreateRecoveryGracePeriod.
func WithExternalCreateRecoveryGracePeriod(d time.Duration) func(o *options) {
	return func(o *options) {
		o.externalCreateRecoveryGracePeriod = d
	}
}

// WithCreateOutcomeUnresolvedAfter sets how long an unanswered krateo.io/external-create-pending may
// last before CreateOutcomeUnknown escalates to CreateOutcomeUnresolved (#140). 0 or unset => the 15m
// default; negative or above 24h makes Build fail. See controller.Options.CreateOutcomeUnresolvedAfter.
func WithCreateOutcomeUnresolvedAfter(d time.Duration) func(o *options) {
	return func(o *options) {
		o.createOutcomeUnresolvedAfter = d
	}
}

// WithPostWriteObserveAfter sets how long after a successful Create or Update the runtime observes the
// object once more (#155). 0 or unset => the 5s default; negative or above 1h makes Build fail. See
// controller.Options.PostWriteObserveAfter.
func WithPostWriteObserveAfter(d time.Duration) func(o *options) {
	return func(o *options) {
		o.postWriteObserveAfter = d
	}
}

// WithSpanAttributes sets attributes on every reconcile root span the controller starts, naming the
// controller (e.g. krateo.composition.gvr) so its traces stay attributable in a process that hosts
// several. See controller.Options.SpanAttributes.
func WithSpanAttributes(attrs ...attribute.KeyValue) func(o *options) {
	return func(o *options) {
		o.spanAttributes = append(o.spanAttributes, attrs...)
	}
}

// WithOwnership makes the controller reconcile only while it holds the coordination.k8s.io Lease
// namespace/name, as identity (the pod name), so that a second process for the same resource waits
// instead of reconciling alongside. Every process that may reconcile the same resource must be given
// the same Lease. The ServiceAccount needs get, create and update on that Lease. See
// controller.Ownership for what Run does with it.
func WithOwnership(namespace, name, identity string) func(o *options) {
	return func(o *options) {
		o.ownership = &controller.Ownership{Namespace: namespace, Name: name, Identity: identity}
	}
}

// WithOwnershipTimings sets the ownership Lease's client-go timings (controller.Ownership's
// LeaseDuration, RenewDeadline and RetryPeriod; zero keeps that one's default). It applies only with
// WithOwnership, in either order, and Build refuses a set controller.ValidateOwnershipTimings rejects.
//
// Every process that competes for the same Lease should be given the same timings: a successor waits
// out the HOLDER's leaseDuration (it is written on the Lease), and a holder renews every retryPeriod.
func WithOwnershipTimings(leaseDuration, renewDeadline, retryPeriod time.Duration) func(o *options) {
	return func(o *options) {
		o.ownershipTimings = &ownershipTimings{leaseDuration: leaseDuration, renewDeadline: renewDeadline, retryPeriod: retryPeriod}
	}
}

// WithTracerProvider gives the controller its own TracerProvider for its reconcile traces (#77)
// instead of the process default (telemetry.TracerProvider, set by telemetry.SetupTracing), the way
// a test records the spans a pass emits. A non-nil provider, even a no-op one, means tracing is ON.
// Same name as provider-runtime's reconciler option. See controller.Options.TracerProvider.
func WithTracerProvider(tp trace.TracerProvider) func(o *options) {
	return func(o *options) {
		o.tracerProvider = tp
	}
}

func WithResyncInterval(d time.Duration) func(o *options) {
	return func(o *options) {
		o.resyncInterval = d
	}
}

func WithLogger(l logging.Logger) func(o *options) {
	return func(o *options) {
		o.logger = l
	}
}

func WithListWatcher(lw controller.ListWatcherConfiguration) func(o *options) {
	return func(o *options) {
		o.listWatcher = lw
	}
}

func WithGlobalRateLimiter(rl workqueue.TypedRateLimiter[any]) func(o *options) {
	return func(o *options) {
		o.globalRateLimiter = rl
	}
}

func WithTelemetryMetrics(m *telemetry.Metrics) func(o *options) {
	return func(o *options) {
		o.metricsRecorder = m
	}
}

func WithMetrics(m metricsserver.Options) func(o *options) {
	return func(o *options) {
		o.metrics = m
	}
}

// WithRateLimitGovernor enables automatic slow-down under server-side rate limits. It has effect
// only for handlers that implement ratelimit.RateLimitKeyer; a handler that does not is never gated.
func WithRateLimitGovernor(g ratelimit.Governor) func(o *options) {
	return func(o *options) {
		o.rateLimitGovernor = g
	}
}

func WithMaxRetries(r int) func(o *options) {
	return func(o *options) {
		o.maxRetries = r
	}
}

func WithWatchAnnotations(anns ...ctrlevent.AnnotationEvent) func(o *options) {
	return func(o *options) {
		if o.watchAnnotations == nil {
			o.watchAnnotations = ctrlevent.NewAnnotationEvents()
		}
		for _, ann := range anns {
			o.watchAnnotations.Add(ann.EventType, ann.Annotation, ann.OnAction, true)
		}
	}
}

func WithActionEvent(onaction ctrlevent.ActionCustomResource, eventType event.EventType) func(o *options) {
	return func(o *options) {
		o.actionsEvent.MutateEvent(onaction, eventType)
	}
}
