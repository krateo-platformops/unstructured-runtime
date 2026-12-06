package controller

import (
	"context"
	"fmt"
	"github.com/krateo-platformops/unstructured-runtime/pkg/ratelimit"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sync"
	"time"

	metricsserver "github.com/krateo-platformops/unstructured-runtime/pkg/metrics/server"

	"github.com/google/go-cmp/cmp"
	"github.com/krateo-platformops/plumbing/kubeutil/event"
	"github.com/krateo-platformops/plumbing/shortid"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/objectref"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/priorityqueue"
	"github.com/krateo-platformops/unstructured-runtime/pkg/listwatcher"
	"github.com/krateo-platformops/unstructured-runtime/pkg/logging"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/krateo-platformops/unstructured-runtime/pkg/pluralizer"
	"github.com/krateo-platformops/unstructured-runtime/pkg/telemetry"
	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

const (
	reasonReconciliationPaused event.Reason = "ReconciliationPaused"
)

const LowPriority = -100 //Low priority for the priorityqueue
const NormalPriority = 0 //Normal priority for the priorityqueue
const HighPriority = 100 //High priority for the priorityqueue

// defaultGracefulShutdownPeriod is the default drain window after context
// cancellation (SIGTERM), matching controller-runtime's manager default.
const defaultGracefulShutdownPeriod = 30 * time.Second

// An ExternalClient manages the lifecycle of an external resource.
// None of the calls here should be blocking. All of the calls should be
// idempotent. For example, Create call should not return AlreadyExists error
// if it's called again with the same parameters or Delete call should not
// return error if there is an ongoing deletion or resource does not exist.
type ExternalClient interface {
	Observe(ctx context.Context, mg *unstructured.Unstructured) (ExternalObservation, error)
	Create(ctx context.Context, mg *unstructured.Unstructured) error
	Update(ctx context.Context, mg *unstructured.Unstructured) error
	Delete(ctx context.Context, mg *unstructured.Unstructured) error
}

// An ExistenceChecker answers the one question incomplete-create recovery actually asks: did the
// external resource get created?
//
// Recovery otherwise falls back to Observe, which answers a broader question — does it exist AND is
// it converged. For some clients that second half does real work that can fail for reasons having
// nothing to do with existence, and then recovery misreads a convergence failure as "we cannot
// determine whether the create landed" and refuses. Permanently: the resource stays wedged, so the
// reconcile that would repair the underlying problem never runs again, and the controller can never
// recover from the very failure that wedged it.
//
// The concrete case: composition-dynamic-controller's Observe runs a full helm reconcile including
// a self-heal apply. A composition missing one permission fails that apply on every attempt, so
// Observe never succeeds and recovery never resolves — even though "does the helm release exist?"
// is cheap, reliable, and already answered earlier in that same function
// (krateo-platformops/core-provider#110, #130).
//
// # What Exists must return when a lookup matched nothing (Diego, 2026-11-29, #137)
//
// A lookup that WOULD find the resource if it existed, and matched nothing, is an ANSWER: return
// (false, nil). The runtime's confirm-the-negative window (Options.ExternalCreateRecoveryGracePeriod,
// 2m by default) re-observes an absent answer while krateo.io/external-create-pending is young, so
// eventual consistency is covered there and not by the handler. A lookup that can MISS an object that
// exists is not that kind of answer and must not report absent. A lookup may answer absent only if the HANDLER DECLARES, for that kind, that ALL of these hold (never
// inferred at runtime, never assumed because the list "succeeded"):
//
//  1. It is complete over the candidates: every page. A single-page listing of a paginated API does
//     NOT qualify: an object beyond the first page reads as absent, and after the window its
//     finalizer is released and the external resource orphaned, which is strictly worse than waiting.
//  2. Its match identifies the object uniquely by fields that cannot change after the create. An
//     OR-of-identifiers match, or mutable fields, does not qualify.
//  3. The confirm window exceeds that API's worst-case listing-visibility lag.
//
// Otherwise the handler returns ExistenceUndetermined (wait), as before.
//
// An error is for a check that could not run or could not conclude: 5xx, timeout, transport, an
// operation still in flight, Pending. See ExistenceUndetermined and ErrExistenceUnanswerable. An error
// waits at any marker age, deletion included; only an absent ANSWER is subject to the window.
//
// Implement this on an ExternalClient that can answer cheaply without doing the convergence work.
// Recovery prefers it and uses Observe only when it is absent, so this is purely additive: an
// ExternalClient that does not implement it behaves exactly as before.
type ExistenceChecker interface {
	// Exists reports whether the external resource for mg exists. It must not attempt to converge,
	// repair or otherwise mutate anything — a failure to converge is not an answer to this question.
	Exists(ctx context.Context, mg *unstructured.Unstructured) (bool, error)
}

// CreateResult is what a create pass did, as a ResultCreator reports it.
type CreateResult struct {
	// Requested: the client asked the external system to create the resource, synchronously or
	// asynchronously. False: it sent no create request, and nothing failed. For example the
	// credential may not grant the create verb, or a referent the create needs may not exist yet.
	Requested bool
	// Reason says why nothing was requested, when Requested is false. It is logged.
	Reason string
	// RecheckAfter asks the runtime to observe this object again after about this long, because the
	// outcome of this pass will settle on its own and nothing else would schedule a look at it: without
	// a hint the next pass waits for a watch event or the next resync. See RecheckAfter on
	// ExternalObservation for the clamp and the rules; they are the same here. Honoured only on a nil
	// error, whatever Requested says. Zero is no hint, exactly as before.
	RecheckAfter time.Duration
	// Conditions the client wants recorded for this create.
	//
	// On a nil error they are applied exactly as ExternalObservation.Conditions are on Observe
	// (core-provider#241): upserted by Type before the runtime's status write, and the runtime stamps
	// its default Synced=ReconcileSuccess ONLY when they carry no Synced. A refusal that will not
	// resolve without a person (no create verb, a credential that may not create) can say so, e.g.
	// Ready=False and Synced=False with its own reason. A wait (an async create, a referent not yet
	// present) can leave Synced to the default.
	//
	// On a non-nil error (since v1.32.1) they are applied too, after the runtime's
	// Ready=Creating/Synced=ReconcileError, so a Ready the client returns replaces Creating, e.g. a
	// create the vendor keeps refusing. Their Synced, if any, is IGNORED on that path: the pass
	// failed, so Synced stays ReconcileError.
	// Return them, don't write them: a status write from inside the call leaves the runtime's copy
	// at a stale resourceVersion (core-provider#258). Nil and empty are equivalent.
	Conditions []metav1.Condition
	// ObservedGeneration: as on ExternalObservation (core-provider#831). When greater than zero and
	// Conditions carry a Ready, status.observedGeneration is written in the same patch as them, never
	// lowered, on every path that applies Conditions (success, not requested, and a failed create's
	// own Ready). Zero is no stamp. Update returns no result, so it has no equivalent.
	ObservedGeneration int64

	// ObservedAnnotationsDigest: as on ExternalObservation. The digest is of the object the handler
	// judged; the runtime's own external-create-* marker writes in this pass come after the handler
	// returns and are not in it, so the stamp differs from the live digest until the confirmation
	// Observe (queued by the write, and by the marker's own watch event) re-stamps. That is the
	// fail-safe direction. Empty is no stamp.
	ObservedAnnotationsDigest string
}

// A ResultCreator tells the runtime whether its create requested anything.
//
// Create returns only an error, so the runtime reads a nil return as "a create was requested". It
// then stamps krateo.io/external-create-succeeded on the object and emits the Normal event
// CreatedExternalResource. A client with paths that return nil WITHOUT requesting a create would
// make both claims about a create that never happened. The false succeeded annotation would also
// keep the object out of incomplete-create recovery (ExternalCreateIncomplete), the one mechanism
// for a create whose result is unknown.
//
// Implement this on such a client. The runtime calls CreateWithResult INSTEAD of Create. On a nil
// error with Requested false, the runtime:
//   - closes krateo.io/external-create-pending (set before the call) with
//     krateo.io/external-create-not-requested, without deleting it: a deletion fires the builder's
//     OnDelete Create trigger, so the next pass would start at once (oasgen-provider#674); the next
//     pass waits for the normal resync instead;
//   - does not stamp krateo.io/external-create-succeeded;
//   - emits no CreatedExternalResource event;
//   - sets Synced to ReconcileSuccess, and leaves Ready as the client persisted it.
//
// The next pass observes again as usual. A non-nil error takes the create-error path whatever the
// result says. Requested true is exactly a nil Create. A client that does not implement this
// interface behaves exactly as before.
type ResultCreator interface {
	CreateWithResult(ctx context.Context, mg *unstructured.Unstructured) (CreateResult, error)
}

// An ExternalObservation is the result of an observation of an external resource.
type ExternalObservation struct {
	// ResourceExists must be true if a corresponding external resource exists
	// for the managed resource.
	ResourceExists bool

	// ResourceUpToDate should be true if the corresponding external resource
	// appears to be up-to-date - i.e. updating the external resource to match
	// the desired state of the managed resource would be a no-op.
	ResourceUpToDate bool

	// RecheckAfter asks the runtime to observe this object again after about this long. A handler
	// whose outcome will settle on its own (an adopt that has not yet converged, a kind it cannot GET)
	// schedules nothing otherwise, so recovery waits a full resync.
	//
	//   zero          no hint: exactly today's behaviour. Every existing handler is unchanged.
	//   otherwise     clamped to [MinRecheckAfter, the resync period]. The floor keeps a handler bug from
	//                 becoming a hot loop; longer than the resync period is what resync already does.
	//   scheduling    AddAfter semantics, NOT a rate-limited requeue: it does not count toward
	//                 NumRequeues. The next pass still goes through the rate-limit gate, and a watch
	//                 event arriving first runs first.
	//   errors        honoured ONLY on a nil error; a non-nil error keeps its existing backoff.
	//
	// It is deliberately not called "Requeue": in this runtime that means a rate-limited retry.
	RecheckAfter time.Duration

	// Conditions the handler wants recorded for this observation. The runtime applies them to the
	// object BEFORE its own status write, so they ride that single write.
	//
	// This exists because a handler CANNOT report a condition by writing one itself. Observe is a
	// read phase and handlers deep-copy their argument to keep it so, which means anything they
	// write is discarded. And a handler that wrote status anyway would be worse than one that
	// stayed silent: this runtime does fetch -> Observe -> SetConditions -> UpdateStatus, so a
	// write from inside Observe leaves the runtime's own object at a stale resourceVersion and its
	// UpdateStatus then 409s on EVERY reconcile, turning a missing condition into a permanent
	// ReconcileError (core-provider#258).
	//
	// So: return what you want recorded, never write it. Nil and empty are equivalent and are the
	// behaviour every existing handler already has.
	//
	// Applied with Upsert semantics, keyed on Type, so a handler owns the condition types it
	// returns and the runtime continues to own Synced.
	Conditions []metav1.Condition

	// ObservedGeneration, when greater than zero, asks the runtime to write
	// status.observedGeneration with these Conditions, IN THE SAME status patch (core-provider#831).
	// observedGeneration then means "the generation the stored conditions describe, refusals
	// included", and a reader that trusts Ready once observedGeneration == metadata.generation relies
	// on the two never being written apart.
	//
	// The runtime NEVER LOWERS an observedGeneration the object already carries. It writes the stamp
	// only on a patch that carries a Ready from Conditions: a handler that sets it without returning a
	// Ready has not said what it judged, so the stamp is dropped and nothing is written. Set the
	// metav1.Condition.ObservedGeneration of each returned condition yourself; those persist as
	// returned.
	//
	// Zero is no stamp and is exactly the behaviour every existing handler has. Set it only on a pass
	// that judged the spec: not on a transient error, a Creating or a Deleting. The pause and the
	// not-declared verdicts are the runtime's own and are stamped by the runtime.
	ObservedGeneration int64

	// ObservedAnnotationsDigest, when not empty, asks the runtime to write
	// status.observedAnnotationsDigest with these Conditions, IN THE SAME status patch (the
	// judged-annotations stamp): "the Ready stored by this write was decided with these annotations in
	// view". Set it to conditions.JudgedAnnotationsDigest(judged.GetAnnotations()) where judged is the
	// object this Observe JUDGED (the one it was handed, plus any listed annotation it wrote itself
	// during the pass). It must NEVER be a digest of an object the handler re-fetched afterwards: that
	// would stamp a concurrent human edit as judged, and a reader would then trust the old verdict
	// against annotations it never saw. A stale digest only fails safe (the reader waits, and the
	// watched edit queues a re-judgement).
	//
	// Like ObservedGeneration it is written only on a patch that carries a Ready from Conditions; a
	// handler that sets it without returning a Ready has not said what it judged, so it is dropped.
	// Set it only on a pass that judged: not on a transient error (the runtime does not stamp the
	// error passes either). The runtime's own Ready verdicts (the pause, CreateNotDeclared,
	// UpdateNotDeclared, CreateWithheldByPolicy) are stamped by the runtime, from the object it judged.
	//
	// Empty is no stamp and is exactly the behaviour every existing handler has.
	ObservedAnnotationsDigest string
}

type ListWatcherConfiguration struct {
	LabelSelector *string
	FieldSelector *string
}

type Options struct {
	Client            dynamic.Interface
	GVR               schema.GroupVersionResource
	Namespace         string
	ResyncInterval    time.Duration
	Recorder          event.Recorder
	ThrottledRecorder event.Recorder
	Logger            logging.Logger
	Metrics           *telemetry.Metrics
	ListWatcher       ListWatcherConfiguration
	Pluralizer        pluralizer.PluralizerInterface
	GlobalRateLimiter workqueue.TypedRateLimiter[any]
	MetricsServer     metricsserver.Server
	WatchAnnotations  ctrlevent.AnnotationEvents
	MaxRetries        int
	ActionsEvent      ctrlevent.ActionsEvent

	// RateLimitGovernor slows reconciliation when a server expresses a rate limit. Nil disables it
	// entirely and the controller behaves exactly as before: no gating, no deferrals, no new
	// conditions. See pkg/ratelimit and docs/design/rate-limit-governor.md.
	RateLimitGovernor ratelimit.Governor

	// GracefulShutdownTimeout bounds how long Run keeps the process alive after its
	// context is cancelled (SIGTERM), letting in-flight reconciles finish before exit.
	// Pointer semantics mirror controller-runtime's manager.Options.GracefulShutdownTimeout:
	//   nil       => default (defaultGracefulShutdownPeriod, 30s)
	//   0         => graceful shutdown disabled (abrupt exit, the pre-drain behavior)
	//   negative  => wait forever for in-flight reconciles
	// The value MUST be set below the pod's terminationGracePeriodSeconds or the kubelet
	// SIGKILLs mid-drain.
	GracefulShutdownTimeout *time.Duration

	// ExternalCreateRecoveryGracePeriod is the confirm-the-negative window of incomplete-create
	// recovery (#137): how long after krateo.io/external-create-pending was set an existence check
	// that ANSWERS "absent" (exists=false, nil error) is re-observed instead of believed. Within it
	// the runtime clears nothing and acts on nothing, so an eventually-consistent API has time to show
	// a create that did land; past it, absent is taken as true: a deleting object runs Delete and
	// releases its finalizer, a live one has the marker cleared and the create retried.
	//
	// The window applies ONLY to an absent answer. An error from the check (marked
	// ExistenceUndetermined, unmarked, or otherwise) is not an answer and waits regardless of the
	// marker's age.
	//
	//   0         => the default, 2m (externalCreateRecoveryGracePeriod): behaviour is unchanged
	//   negative  => New returns an error
	//   above 24h => New returns an error (maxExternalCreateRecoveryGracePeriod)
	//   otherwise => used as given, shorter or longer than the default
	//
	// The 2m default is the historical value and is NOT measured against any vendor's lag: a consumer
	// must set the window from its own measurement of its API's worst-case listing-visibility lag, and
	// the handler may report absent only under the preconditions on ExistenceUndetermined's sibling
	// ErrExistenceUnanswerable ("When it must NOT"): complete over all pages, unique by immutable
	// fields, window above the lag.
	//
	// A controller is built for one GVR, so the window is per kind: two versions of one kind are two
	// controllers and may set different windows.
	//
	// What a longer window costs: a create that really never landed is retried that much later, and a
	// deletion whose check answers absent waits that long before Delete runs and the finalizer is
	// released. What a shorter one risks: a duplicate external resource when the API is slower to show
	// a created one than the window. The cap exists so a unit mistake (hours for seconds) cannot park
	// every deletion for days.
	ExternalCreateRecoveryGracePeriod time.Duration

	// CreateOutcomeUnresolvedAfter is how long krateo.io/external-create-pending may stay unanswered
	// (its own timestamp is the clock) before a non-deleting object's Ready=False/CreateOutcomeUnknown
	// escalates to Ready=False/CreateOutcomeUnresolved (#140): a message that states the marker's age,
	// says a "no match" is not proof of absence, and gives both ways out, instead of one that promises
	// to clear by itself. One Warning event is recorded on the transition.
	//
	// It applies to an existence check that ERRORS (marked ExistenceUndetermined, or unmarked). An
	// answer ends the state whatever the age, and a check marked ExistenceUnanswerable keeps its own
	// message (#119). A deleting object is NOT subject to the bound: Ready=False/
	// DeletionWaitsOnCreateOutcome is set on the first pass that sees the deletionTimestamp while the
	// marker is unanswered. Neither report changes the marker, the existence-check precedence or the
	// create/recovery behaviour, and neither releases a finalizer.
	//
	//   0         => the default, 15m (createOutcomeUnresolvedAfter)
	//   negative  => New returns an error
	//   above 24h => New returns an error (maxCreateOutcomeUnresolvedAfter)
	//   otherwise => used as given
	//
	// The 15m default is NOT measured against any vendor: it is a first value (five resync intervals at
	// the 3m default), chosen to be well past the 2m confirm-the-negative window and short enough to be
	// seen. Set it from your own API's worst-case time to answer. The 24h cap, the same as
	// ExternalCreateRecoveryGracePeriod's, exists so a unit mistake cannot turn the escalation off for days.
	// It is per controller, hence per kind.
	CreateOutcomeUnresolvedAfter time.Duration

	// PostWriteObserveAfter is how long after a SUCCESSFUL Create or Update the runtime observes the
	// object once more (#155). Without it the Ready the handler wrote during the action (Creating,
	// Updating) stood until the next resync, although the external resource had already converged:
	// measured as 132 s after the vendor had the new value, with a 180 s resync.
	//
	// One Observe is queued per successful write, with AddAfter semantics (not a rate-limited
	// requeue: it does not count toward NumRequeues) and LowPriority, through the same scheduler as
	// a handler's RecheckAfter. A pending recheck for the object that fires no later makes it
	// redundant, so a burst of writes queues one. A handler's own CreateResult.RecheckAfter, when
	// set, replaces this delay for that create. Nothing is queued after a failed action, a create the
	// client reported it did not request, or a verb the policy withheld: none of them is a
	// successful write.
	//
	//   0         => the default, 5s (defaultPostWriteObserveAfter)
	//   negative  => New returns an error
	//   above 1h  => New returns an error (maxPostWriteObserveAfter)
	//   otherwise => used as given, then clamped like RecheckAfter to [MinRecheckAfter, ResyncInterval]
	//
	// The follow-up is a CONFIRMATION (Event.PostWrite): it writes Ready when the resource has
	// converged and does nothing else. Absent after a Create, or drifted after an Update, means the
	// vendor has not caught up yet; that pass dispatches no Create or Update and queues no further
	// follow-up, and Ready keeps what the action wrote until a watch event or the resync, exactly
	// as before this option existed. So a vendor slower than the delay is never exposed to a
	// duplicate Create or a chain of Updates; it only keeps today's resync latency.
	//
	// Why a delay and not an immediate Observe: the runtime treats an external API as eventually
	// consistent (ExternalCreateRecoveryGracePeriod, 2m by default), and an Observe before the write
	// is visible would confirm nothing. The 5s default is NOT measured against any vendor: set it from
	// your API's write-to-read lag to make the confirmation land.
	PostWriteObserveAfter time.Duration

	// TracerProvider is this controller's TracerProvider for its reconcile traces (#77). Nil, the
	// default, reads the process default (telemetry.TracerProvider, set by SetupTracing) on every
	// pass, so tracing configured after New still takes effect. Set it to give one controller its
	// own provider; a test sets an in-memory one to record the spans a pass emits. Any non-nil
	// provider, even a no-op one, means tracing is ON: the controller then writes the
	// krateo.io/traceparent-continued marker. Mirrors provider-runtime's WithTracerProvider.
	TracerProvider trace.TracerProvider

	// SpanAttributes are set on every reconcile root span this controller starts, so a process that
	// hosts several controllers (core-provider's cdc pool) keeps each one's traces attributable. The
	// span already names the object (k8s.object.kind/name/namespace); these name the controller, e.g.
	// krateo.composition.gvr. Nil: none, as before.
	SpanAttributes []attribute.KeyValue

	// Ownership makes Run reconcile only while it holds a coordination.k8s.io Lease, so a second
	// process for the same resource waits instead of reconciling alongside. Nil: no Lease. See
	// Ownership.
	Ownership *Ownership
}

func (o Options) validate() error {
	if o.Client == nil {
		return fmt.Errorf("client is required")
	}
	if o.GVR.Empty() {
		return fmt.Errorf("GVR is required")
	}
	if o.Recorder == nil {
		return fmt.Errorf("recorder is required")
	}
	if o.Logger == nil {
		return fmt.Errorf("logger is required")
	}
	if o.Pluralizer == nil {
		return fmt.Errorf("pluralizer is required")
	}
	if o.GlobalRateLimiter == nil {
		return fmt.Errorf("global rate limiter is required")
	}
	if o.ResyncInterval <= 0 {
		return fmt.Errorf("resync interval must be greater than 0")
	}
	if o.MaxRetries < 0 {
		return fmt.Errorf("max retries must be greater than or equal to 0")
	}
	if o.ExternalCreateRecoveryGracePeriod < 0 {
		return fmt.Errorf("external create recovery grace period must be greater than or equal to 0 (0 = the %s default)", externalCreateRecoveryGracePeriod)
	}
	if o.ExternalCreateRecoveryGracePeriod > maxExternalCreateRecoveryGracePeriod {
		return fmt.Errorf("external create recovery grace period %s exceeds the %s maximum", o.ExternalCreateRecoveryGracePeriod, maxExternalCreateRecoveryGracePeriod)
	}
	if o.CreateOutcomeUnresolvedAfter < 0 {
		return fmt.Errorf("create outcome unresolved bound must be greater than or equal to 0 (0 = the %s default)", createOutcomeUnresolvedAfter)
	}
	if o.CreateOutcomeUnresolvedAfter > maxCreateOutcomeUnresolvedAfter {
		return fmt.Errorf("create outcome unresolved bound %s exceeds the %s maximum", o.CreateOutcomeUnresolvedAfter, maxCreateOutcomeUnresolvedAfter)
	}
	if o.PostWriteObserveAfter < 0 {
		return fmt.Errorf("post-write observe delay must be greater than or equal to 0 (0 = the %s default)", defaultPostWriteObserveAfter)
	}
	if o.PostWriteObserveAfter > maxPostWriteObserveAfter {
		return fmt.Errorf("post-write observe delay %s exceeds the %s maximum", o.PostWriteObserveAfter, maxPostWriteObserveAfter)
	}
	return o.Ownership.validate()
}

type Controller struct {
	metricsServer metricsserver.Server
	pluralizer    pluralizer.PluralizerInterface
	dynamicClient dynamic.Interface
	gvr           schema.GroupVersionResource
	queue         priorityqueue.PriorityQueue[any]
	items         *sync.Map
	// ownMarkers holds the external-create-* marker values this runtime is about to write, keyed by
	// namespace/name/key. See noteOwnMarkers and the UpdateFunc.
	ownMarkers        *sync.Map
	informer          cache.Controller
	recorder          event.Recorder
	throttledRecorder event.Recorder
	logger            logging.Logger
	metrics           *telemetry.Metrics
	externalClient    ExternalClient
	maxRetries        int
	governor          ratelimit.Governor
	objects           *objectGate
	// traces is the per-object krateo.io/traceparent memo (#77, traces.go). The zero value is ready.
	traces traceMemo
	// tracerProv is Options.TracerProvider; nil reads telemetry.TracerProvider on every pass.
	tracerProv trace.TracerProvider
	// spanAttrs is Options.SpanAttributes, set on every reconcile root.
	spanAttrs []attribute.KeyValue
	// runCtx is the context Run was given, cancelled at SIGTERM. A worker waiting for a local slot
	// waits on it, because reconcileCtx stays live through a drain.
	runCtx context.Context

	// gracefulShutdownTimeout is the resolved drain window used by Run on shutdown.
	// Guarded by gracefulShutdownMu so SetGracefulShutdownTimeout does not race Run's read.
	gracefulShutdownMu      sync.RWMutex
	gracefulShutdownTimeout time.Duration

	// ownership is Options.Ownership; nil runs without a Lease. ownershipState records what the
	// Lease attempts have shown, for ReadyzCheck and the holder log.
	ownership *Ownership
	// selector is the ListWatcher's label selector, parsed once (core-provider#533). The informer
	// delivers only objects that match it; fetch applies the same test to every LIVE re-read, so an
	// object that left this controller's selector after its event was queued is not acted on.
	// Nil when no label selector is configured.
	selector       labels.Selector
	ownershipState ownershipState
	// resyncPeriod is Options.ResyncInterval, the ceiling a handler's RecheckAfter is clamped to.
	resyncPeriod time.Duration
	// createRecoveryGrace is Options.ExternalCreateRecoveryGracePeriod resolved: never zero (#137).
	createRecoveryGrace time.Duration
	// createOutcomeUnresolvedAfter is Options.CreateOutcomeUnresolvedAfter resolved: never zero (#140).
	createOutcomeUnresolvedAfter time.Duration
	// postWriteObserveAfter is Options.PostWriteObserveAfter resolved: never zero (#155).
	postWriteObserveAfter time.Duration
	// recheckPending holds, per object, the deadline of a recheck already queued, so a burst of passes
	// that each carry a hint queues one recheck and not one each.
	recheckPending sync.Map
}

var (
	reconcileTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "controller_reconcile_total",
			Help: "Total number of reconciliations",
		},
		[]string{"kind", "namespace", "result"},
	)

	reconcileDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name: "controller_reconcile_duration_seconds",
			Help: "Time spent reconciling",
		},
		[]string{"kind", "namespace"},
	)
)

// wireSaturationMetrics points the saturation gauges at a governor that can report them. A governor
// with saturation off still satisfies the interface; the gauges then report nothing.
func wireSaturationMetrics(m *telemetry.Metrics, g ratelimit.Governor) {
	if src, ok := g.(telemetry.SaturationSource); ok {
		m.SetSaturationSource(src)
	}
}

func init() {
	prometheus.MustRegister(reconcileTotal)
	prometheus.MustRegister(reconcileDuration)
}

func New(sid *shortid.Shortid, opts Options) (*Controller, error) {
	if err := opts.validate(); err != nil {
		opts.Logger.Error(err, "Invalid controller options")
		return nil, fmt.Errorf("invalid controller options: %w", err)
	}
	var selector labels.Selector
	if ls := opts.ListWatcher.LabelSelector; ls != nil && *ls != "" {
		s, err := labels.Parse(*ls)
		if err != nil {
			return nil, fmt.Errorf("parsing the ListWatcher label selector %q: %w", *ls, err)
		}
		selector = s
	}
	queue := priorityqueue.New("controller", func(o *priorityqueue.Opts[any]) {
		o.RateLimiter = opts.GlobalRateLimiter
	})

	// Wrap the queue with metrics instrumentation if metrics are available
	var finalQueue priorityqueue.PriorityQueue[any] = queue
	if opts.Metrics != nil {
		finalQueue = NewInstrumentedQueue(queue, opts.Metrics)
	}
	items := &sync.Map{}
	ownMarkers := &sync.Map{}

	lw, err := listwatcher.Create(listwatcher.CreateOption{
		Client:        opts.Client,
		GVR:           opts.GVR,
		LabelSelector: opts.ListWatcher.LabelSelector,
		FieldSelector: opts.ListWatcher.FieldSelector,
		Namespace:     opts.Namespace,
	})
	if err != nil {
		opts.Logger.Error(err, "Failed to create listwatcher.")
		return nil, fmt.Errorf("failed to create listwatcher: %w", err)
	}

	_, informer := cache.NewInformerWithOptions(cache.InformerOptions{
		ListerWatcher: lw,
		ObjectType:    &unstructured.Unstructured{},
		ResyncPeriod:  opts.ResyncInterval,
		Indexers:      cache.Indexers{},
		Handler: cache.ResourceEventHandlerFuncs{
			AddFunc: func(obj interface{}) {
				log := opts.Logger
				el, ok := obj.(*unstructured.Unstructured)
				if !ok {
					log.Warn("Object is not an unstructured.")
					return
				}

				item := ctrlevent.Event{
					EventType: opts.ActionsEvent.GetEventType(ctrlevent.CRCreated),
					ObjectRef: objectref.ObjectRef{
						APIVersion: el.GetAPIVersion(),
						Kind:       el.GetKind(),
						Name:       el.GetName(),
						Namespace:  el.GetNamespace(),
					},
					QueuedAt: time.Now(),
				}
				dig := ctrlevent.DigestForEvent(item)

				// Checking if the object is already being processed
				priority := NormalPriority
				annotations := el.GetAnnotations()
				if annotations == nil {
					priority = NormalPriority
				}
				_, ok = annotations[meta.AnnotationKeyExternalCreateFailed]
				_, ok_pending := annotations[meta.AnnotationKeyExternalCreatePending]
				_, ok_succedeed := annotations[meta.AnnotationKeyExternalCreateSucceeded]
				if ok || ok_pending || ok_succedeed {
					priority = LowPriority //These are events that are already being processed, so we can lower the priority
				}

				if _, loaded := items.LoadOrStore(dig, struct{}{}); !loaded {
					log.WithValues(
						"kind", item.ObjectRef.Kind,
						"apiVersion", item.ObjectRef.APIVersion,
						"name", item.ObjectRef.Name,
						"namespace", item.ObjectRef.Namespace,
						"queuedAt", item.QueuedAt,
					).Debug("Adding Observe event to queue", "priority", priority)
					// Generally a user event, occurs when a user creates a resource or the resource is first seen
					// by the controller. We want to process these events as soon as possible, so we add them to the front of the queue.
					// However, if the resource has an annotation that indicates it is being processed, we lower the priority.
					queue.AddWithOpts(priorityqueue.AddOpts{
						RateLimited: false,
						Priority:    priority,
					}, item)
				}
			},
			UpdateFunc: func(old, new interface{}) {
				log := opts.Logger
				oldUns, ok := old.(*unstructured.Unstructured)
				if !ok {
					log.Warn("Object is not an unstructured.")
					return
				}

				newUns, ok := new.(*unstructured.Unstructured)
				if !ok {
					log.Warn("Object is not an unstructured.")
					return
				}

				if meta.WasDeleted(newUns) {
					log.Debug(fmt.Sprintf("Object %s/%s is being deleted", newUns.GetNamespace(), newUns.GetName()))

					item := ctrlevent.Event{
						EventType: opts.ActionsEvent.GetEventType(ctrlevent.CRDeleted),
						ObjectRef: objectref.ObjectRef{
							APIVersion: newUns.GetAPIVersion(),
							Kind:       newUns.GetKind(),
							Name:       newUns.GetName(),
							Namespace:  newUns.GetNamespace(),
						},
						QueuedAt: time.Now(),
					}

					dig := ctrlevent.DigestForEvent(item)

					if _, loaded := items.LoadOrStore(dig, struct{}{}); !loaded {
						log.WithValues(
							"kind", item.ObjectRef.Kind,
							"apiVersion", item.ObjectRef.APIVersion,
							"name", item.ObjectRef.Name,
							"namespace", item.ObjectRef.Namespace,
							"queuedAt", item.QueuedAt,
						).Debug("Adding Delete event to queue", "priority", HighPriority)
						// Generally this is a pending delete event, where the resource has a deletion timestamp but was not effectively deleted yet.
						// We want to process these events as soon as possible, so we add the event with high priority.
						// This is a user event, so we want to process it quickly.
						queue.AddWithOpts(priorityqueue.AddOpts{
							RateLimited: false,
							Priority:    HighPriority,
						}, item)
					}
					return
				}

				if len(opts.WatchAnnotations) > 0 {
					// Check if any of the annotations we are watching have changed
					for _, event := range opts.WatchAnnotations {
						oldValue, oldExists := oldUns.GetAnnotations()[event.Annotation]
						newValue, newExists := newUns.GetAnnotations()[event.Annotation]

						// THE RUNTIME'S OWN MARKER WRITES QUEUE NOTHING. external-create-pending/-succeeded/
						// -failed are judged annotations, so a person's edit of them is watched, but the
						// runtime also writes them on every create attempt, and an annotation event is
						// queued unrate-limited: each attempt's marker write would become an immediate
						// Observe, which sees the resource not yet visible and queues a second Create,
						// ahead of the confirmation Observe and the error backoff. The runtime records
						// every marker value before it writes it (noteOwnMarkers); an update whose new
						// value is exactly that recorded value is its own write and is skipped. A removal
						// (a person clearing the marker, or the runtime's own clear), a changed value and
						// a value the runtime did not write all still trigger, as before.
						if newExists && isOwnMarkerKey(event.Annotation) {
							if v, ok := ownMarkers.Load(markerKey(newUns, event.Annotation)); ok && v == newValue {
								continue
							}
						}

						deletedCondition := !newExists && oldExists
						createdCondition := newExists && !oldExists
						changedCondition := oldExists && newExists && !cmp.Equal(oldValue, newValue)
						anyConditions := deletedCondition || createdCondition || changedCondition

						trigger := false
						action := event.OnAction
						if action == ctrlevent.OnDelete && deletedCondition ||
							action == ctrlevent.OnCreate && createdCondition ||
							action == ctrlevent.OnChange && changedCondition ||
							action == ctrlevent.OnAny && anyConditions {
							trigger = true
						}
						if trigger {
							item := ctrlevent.Event{
								EventType: event.EventType,
								ObjectRef: objectref.ObjectRef{
									APIVersion: newUns.GetAPIVersion(),
									Kind:       newUns.GetKind(),
									Name:       newUns.GetName(),
									Namespace:  newUns.GetNamespace(),
								},
								QueuedAt: time.Now(),
							}

							log.WithValues(
								"kind", item.ObjectRef.Kind,
								"apiVersion", item.ObjectRef.APIVersion,
								"name", item.ObjectRef.Name,
								"namespace", item.ObjectRef.Namespace,
								"queuedAt", item.QueuedAt,
							).Debug("Adding event to queue for annotation change", "priority", NormalPriority, "eventType", event.EventType, "annotation", event.Annotation)
							// Generally a user event, occurs when a user changes an annotation we are watching. We want to process these events as soon as possible, so we add them to the front of the queue.
							// We use normal priority because these are user events that should be processed quickly, but they are not as urgent as create or delete events.
							// This is a user event, so we want to process it quickly.
							queue.AddWithOpts(priorityqueue.AddOpts{
								RateLimited: false,
								Priority:    NormalPriority,
							}, item)

							return
						}
					}
				}

				// Check if ResourceVersion changed to distinguish between:
				// 1. Periodic resync (same ResourceVersion) - should queue Observe
				// 2. Status-only update (different ResourceVersion, same spec) - should IGNORE
				// 3. Spec change (different ResourceVersion, different spec) - should queue Update
				oldResourceVersion := oldUns.GetResourceVersion()
				newResourceVersion := newUns.GetResourceVersion()

				newSpec, _, err := unstructured.NestedMap(newUns.Object, "spec")
				if err != nil {
					log.Error(err, "getting new object spec")
					return
				}

				oldSpec, _, err := unstructured.NestedMap(oldUns.Object, "spec")
				if err != nil {
					log.Error(err, "getting old object spec")
					return
				}

				diff := cmp.Diff(newSpec, oldSpec)

				if len(diff) > 0 {
					// Spec changed - user-initiated update
					item := ctrlevent.Event{
						EventType: opts.ActionsEvent.GetEventType(ctrlevent.CRUpdated),
						ObjectRef: objectref.ObjectRef{
							APIVersion: newUns.GetAPIVersion(),
							Kind:       newUns.GetKind(),
							Name:       newUns.GetName(),
							Namespace:  newUns.GetNamespace(),
						},
						QueuedAt: time.Now(),
					}

					dig := ctrlevent.DigestForEvent(item)

					if _, loaded := items.LoadOrStore(dig, struct{}{}); !loaded {
						log.WithValues(
							"kind", item.ObjectRef.Kind,
							"apiVersion", item.ObjectRef.APIVersion,
							"name", item.ObjectRef.Name,
							"namespace", item.ObjectRef.Namespace,
							"queuedAt", item.QueuedAt,
						).Debug("Adding Update event to queue (spec changed)", "priority", HighPriority)
						queue.AddWithOpts(priorityqueue.AddOpts{
							RateLimited: false,
							Priority:    HighPriority,
						}, item)
					}
				} else if oldResourceVersion == newResourceVersion {
					// Periodic resync from informer - ResourceVersion unchanged
					item := ctrlevent.Event{
						EventType: opts.ActionsEvent.GetEventType(ctrlevent.CRObserved),
						ObjectRef: objectref.ObjectRef{
							APIVersion: newUns.GetAPIVersion(),
							Kind:       newUns.GetKind(),
							Name:       newUns.GetName(),
							Namespace:  newUns.GetNamespace(),
						},
						QueuedAt: time.Now(),
					}

					dig := ctrlevent.DigestForEvent(item)

					if _, loaded := items.LoadOrStore(dig, struct{}{}); !loaded {
						log.WithValues(
							"kind", item.ObjectRef.Kind,
							"apiVersion", item.ObjectRef.APIVersion,
							"name", item.ObjectRef.Name,
							"namespace", item.ObjectRef.Namespace,
							"queuedAt", item.QueuedAt,
						).Debug("Adding Observe event to queue (periodic resync)", "priority", LowPriority)
						queue.AddWithOpts(priorityqueue.AddOpts{
							RateLimited: false,
							Priority:    LowPriority,
						}, item)
					}
				} else {
					// ResourceVersion changed but spec didn't - this is a status-only update from the controller itself
					// IGNORE to prevent self-triggering loop
					log.WithValues(
						"kind", newUns.GetKind(),
						"name", newUns.GetName(),
						"namespace", newUns.GetNamespace(),
						"oldResourceVersion", oldResourceVersion,
						"newResourceVersion", newResourceVersion,
					).Debug("Ignoring status-only update")
				}

			},
			DeleteFunc: func(obj interface{}) {
				log := opts.Logger

				// Attempt to cast the object to *unstructured.Unstructured
				el, ok := obj.(*unstructured.Unstructured)
				if !ok {
					// If the cast fails, check if it's a Tombstone (DeletedFinalStateUnknown)
					tombstone, ok := obj.(cache.DeletedFinalStateUnknown)
					if !ok {
						log.Warn("Failed to recover object from DeleteFunc: unknown type")
						return
					}
					// Recover the last known state of the object from the tombstone
					el, ok = tombstone.Obj.(*unstructured.Unstructured)
					if !ok {
						log.Warn("Tombstone does not contain an unstructured object")
						return
					}
				}

				// The object is gone from the informer, deleted or not (tombstones included): its marker
				// records go with it, so churn cannot grow the map without bound.
				forgetOwnMarkers(ownMarkers, el)

				if el.GetDeletionTimestamp() == nil {
					log.WithValues(
						"name", el.GetName(),
						"apiVersion", el.GetAPIVersion(),
						"kind", el.GetKind(),
						"namespace", el.GetNamespace(),
					).Info("Object exited controller control without deletion request. Skipping external resource cleanup.")
					return
				}

				log.Debug(fmt.Sprintf("Deleting object %s/%s", el.GetNamespace(), el.GetName()))

				item := ctrlevent.Event{
					EventType: opts.ActionsEvent.GetEventType(ctrlevent.CRDeleted),
					ObjectRef: objectref.ObjectRef{
						APIVersion: el.GetAPIVersion(),
						Kind:       el.GetKind(),
						Name:       el.GetName(),
						Namespace:  el.GetNamespace(),
					},
					QueuedAt: time.Now(),
				}

				log.WithValues(
					"kind", item.ObjectRef.Kind,
					"apiVersion", item.ObjectRef.APIVersion,
					"name", item.ObjectRef.Name,
					"namespace", item.ObjectRef.Namespace,
					"queuedAt", item.QueuedAt,
				).Debug("Adding Delete event to queue")
				// Generally this is a delete event where the resource is already gone. We want to process these events as soon as possible, so we add the event with high priority.
				// This is a user event, so we want to process it quickly.
				queue.AddWithOpts(priorityqueue.AddOpts{
					RateLimited: false,
					Priority:    HighPriority,
				}, item)
			},
		},
	})
	gracefulShutdownTimeout := defaultGracefulShutdownPeriod
	if opts.GracefulShutdownTimeout != nil {
		gracefulShutdownTimeout = *opts.GracefulShutdownTimeout
	}

	createRecoveryGrace := opts.ExternalCreateRecoveryGracePeriod
	if createRecoveryGrace == 0 {
		createRecoveryGrace = externalCreateRecoveryGracePeriod
	}

	unresolvedAfter := opts.CreateOutcomeUnresolvedAfter
	if unresolvedAfter == 0 {
		unresolvedAfter = createOutcomeUnresolvedAfter
	}

	postWriteAfter := opts.PostWriteObserveAfter
	if postWriteAfter == 0 {
		postWriteAfter = defaultPostWriteObserveAfter
	}

	wireSaturationMetrics(opts.Metrics, opts.RateLimitGovernor)

	return &Controller{
		dynamicClient:           opts.Client,
		gvr:                     opts.GVR,
		items:                   items,
		ownMarkers:              ownMarkers,
		recorder:                opts.Recorder,
		throttledRecorder:       opts.ThrottledRecorder,
		logger:                  opts.Logger,
		metrics:                 opts.Metrics,
		informer:                informer,
		queue:                   finalQueue,
		pluralizer:              opts.Pluralizer,
		metricsServer:           opts.MetricsServer,
		maxRetries:              opts.MaxRetries,
		governor:                opts.RateLimitGovernor,
		tracerProv:              opts.TracerProvider,
		spanAttrs:               opts.SpanAttributes,
		objects:                 newObjectGate(),
		gracefulShutdownTimeout: gracefulShutdownTimeout,
		ownership:               opts.Ownership,
		selector:                selector,
		resyncPeriod:            opts.ResyncInterval,
		createRecoveryGrace:     createRecoveryGrace,

		createOutcomeUnresolvedAfter: unresolvedAfter,
		postWriteObserveAfter:        postWriteAfter,
	}, nil
}

func (c *Controller) SetExternalClient(ec ExternalClient) {
	c.externalClient = ec
}

// Run begins watching and syncing.
// Run starts the informer and worker pool and blocks until ctx is cancelled (SIGTERM). On
// cancellation it performs a bounded graceful drain: it stops accepting new work and lets
// in-flight reconciles finish under a context that is NOT cancelled by the signal, up to
// GracefulShutdownTimeout, before returning. See Options.GracefulShutdownTimeout for the knob.
func (c *Controller) Run(ctx context.Context, numWorkers int) error {
	defer utilruntime.HandleCrash()
	// Idempotent (CAS-guarded): guarantees the queue is shut down on any early return below
	// (e.g. cache-sync failure). The drain path also calls ShutDown explicitly.
	defer c.queue.ShutDown()

	c.logger.Info("Starting controller")
	// "OFF BY DEFAULT" MUST BE VISIBLE. An operator who believes rate-limit protection is on and does
	// not have it is worse off than one who knows they do not, and the two configurations behave
	// identically until a server starts refusing. Both halves are named, because either alone
	// leaves the gate open: a governor with a handler that is not a RateLimitKeyer gates nothing.
	_, keyed := c.externalClient.(ratelimit.RateLimitKeyer)
	// The local capacity (#66) gates every pass, keyed or not, so "gating" is true with it even for a
	// handler that names no key.
	saturating := false
	if lc, ok := c.governor.(interface{ LocalCapacity() int }); ok {
		saturating = lc.LocalCapacity() > 0
	}
	c.logger.Info("Rate-limit governor",
		"configured", c.governor != nil,
		"handlerProvidesKeys", keyed,
		"localSaturation", saturating,
		"gating", c.governor != nil && (keyed || saturating))
	// The informer runs under the caller's ctx, so event intake stops the instant SIGTERM
	// cancels it — no new work is admitted once shutdown begins.
	// A governor with a background loop (the CPU sampler, #66) runs for exactly the controller's
	// lifetime. Started here because nothing else would: without it the local capacity stays at 1, and
	// the governor says so on every deferred object rather than passing it off as the startup ramp.
	if starter, ok := c.governor.(ratelimit.Starter); ok {
		go func() {
			if err := starter.Start(ctx); err != nil {
				c.logger.Error(err, "Rate-limit governor's background loop stopped")
			}
		}()
	}
	go c.informer.Run(ctx.Done())

	// Start metrics server in goroutine so it doesn't block
	if c.metricsServer != nil {
		go func() {
			if err := c.metricsServer.WithLogger(c.logger).Start(ctx); err != nil {
				c.logger.Error(err, "metrics server failed")
			}
		}()
	}

	// Wait for all involved caches to be synced, before
	// processing items from the queue is started
	c.logger.Info("waiting for informer caches to sync")
	if !cache.WaitForCacheSync(ctx.Done(), c.informer.HasSynced) {
		err := fmt.Errorf("failed to wait for informers caches to sync")
		utilruntime.HandleError(err)
		return err
	}

	// With Ownership, no worker starts until this process holds the Lease. The informer above keeps
	// queuing meanwhile, which is why it was started first.
	var ownershipLost <-chan struct{}
	if c.ownership != nil {
		lead, release, err := c.acquireOwnership(ctx)
		if err != nil {
			return err
		}
		if lead == nil {
			return nil // stopped before owning: no worker ran, so there is nothing to drain
		}
		// Deferred, so it runs after the drain below returns: the next owner starts only once this
		// one has stopped writing.
		defer release()
		ownershipLost = lead.Done()
	}

	// reconcileCtx is derived from context.Background(), NOT from the caller's ctx, so an
	// in-flight reconcile keeps a live context (its API writes complete) even after SIGTERM
	// cancels ctx. It is cancelled only once the drain finishes or the grace period expires.
	reconcileCtx, reconcileCancel := context.WithCancel(context.Background())
	defer reconcileCancel()

	// stopWorkers stops wait.Until from relaunching runWorker once we begin draining.
	stopWorkers := make(chan struct{})
	var wg sync.WaitGroup

	c.runCtx = ctx

	c.logger.Info(fmt.Sprintf("Starting workers: %d", numWorkers))
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// wait.Until preserves the panic-restart-with-2s-backoff behavior. runWorker
			// returns when the queue is shut down (GetWithPriority reports shutdown), and
			// closing stopWorkers stops the relaunch. Neither cancels reconcileCtx, so an
			// in-flight reconcile is never severed by loop teardown — only by the explicit
			// reconcileCancel() below once the grace period is exhausted.
			wait.Until(func() {
				c.runWorker(reconcileCtx)
			}, 2*time.Second, stopWorkers)
		}()
	}
	c.logger.Info("Controller ready.")

	select {
	case <-ctx.Done(): // SIGTERM (or caller cancel): begin the bounded drain.
	case <-ownershipLost:
		// The Lease could not be renewed, so another process may already own the resource. Stop
		// writing now rather than after a drain: cancel in-flight reconciles at once, and do not
		// wait for them, exactly as a zero grace period does.
		c.logger.Info("Lost the ownership lease; cancelling in-flight reconciles at once", "lease", c.ownership.describe())
		close(stopWorkers)
		c.queue.ShutDown()
		reconcileCancel()
		return ErrOwnershipLost
	}
	timeout := c.getGracefulShutdownTimeout()
	c.logger.Info("Stopping controller; draining in-flight reconciles", "gracePeriod", timeout.String())

	// Stop relaunching workers and wake any worker parked in GetWithPriority.
	close(stopWorkers)
	c.queue.ShutDown()

	if timeout == 0 {
		// Graceful shutdown disabled: reproduce the pre-drain behavior exactly — cancel in-flight
		// reconciles and return immediately WITHOUT awaiting workers. Awaiting them here would let a
		// reconcile that ignores ctx hold the process open indefinitely, which the old fire-and-forget
		// code never did. The workers exit under the cancelled reconcileCtx / shut-down queue as the
		// process tears down.
		reconcileCancel()
		return nil
	}

	drained := make(chan struct{})
	go func() { wg.Wait(); close(drained) }()

	if timeout < 0 {
		<-drained // wait forever for in-flight reconciles
		c.logger.Info("All workers drained cleanly")
		return nil
	}

	select {
	case <-drained:
		c.logger.Info("All workers drained cleanly")
	case <-time.After(timeout):
		// Grace period expired: cancel in-flight reconciles and return. A reconcile that
		// honors ctx unwinds promptly; one that ignores it is abandoned (the process exits
		// and the pod's terminationGracePeriodSeconds is the hard ceiling).
		c.logger.Info("Graceful shutdown period expired; cancelling in-flight reconciles")
		reconcileCancel()
	}
	return nil
}

// SetGracefulShutdownTimeout overrides the drain window at runtime. Losing the ownership Lease does
// not go through it: Run cancels in-flight reconciles directly on that path (see Ownership).
func (c *Controller) SetGracefulShutdownTimeout(d time.Duration) {
	c.gracefulShutdownMu.Lock()
	defer c.gracefulShutdownMu.Unlock()
	c.gracefulShutdownTimeout = d
}

func (c *Controller) getGracefulShutdownTimeout() time.Duration {
	c.gracefulShutdownMu.RLock()
	defer c.gracefulShutdownMu.RUnlock()
	return c.gracefulShutdownTimeout
}
