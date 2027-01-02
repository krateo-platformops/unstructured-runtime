package controller

import (
	"context"
	"fmt"
	"github.com/krateo-platformops/plumbing/managementpolicy"
	"github.com/krateo-platformops/unstructured-runtime/pkg/ratelimit"
	"k8s.io/client-go/util/retry"
	"time"
	"unicode/utf8"

	"github.com/krateo-platformops/plumbing/kubeutil/event"
	"github.com/krateo-platformops/plumbing/shortid"
	"github.com/krateo-platformops/plumbing/tracecontext"
	contextutils "github.com/krateo-platformops/unstructured-runtime/pkg/context"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/objectref"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/priorityqueue"
	"github.com/krateo-platformops/unstructured-runtime/pkg/errors"
	"github.com/krateo-platformops/unstructured-runtime/pkg/logging"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/krateo-platformops/unstructured-runtime/pkg/telemetry"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools"
	unstructuredtools "github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"

	"slices"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	runtimeUtil "k8s.io/apimachinery/pkg/util/runtime"
)

const (
	finalizerName = "composition.krateo.io/finalizer"
)

// Event reasons.
const (
	reasonCannotInitialize event.Reason = "CannotInitializeManagedResource"
	// reasonCreateOutcomePending is distinct from reasonCannotInitialize on purpose: an operator
	// filtering events needs to tell "transient, wait" from "needs a human", and both arrive on the
	// same object from the same branch.
	reasonCreateOutcomePending event.Reason = "CreateOutcomePending"
	// reasonKeptExistenceUnanswerable (#119): an object being deleted whose existence check the handler
	// declared permanently unanswerable had its finalizer released WITHOUT a Delete; the external
	// resource, if any, is kept. An event and not a condition: the object is going away with it.
	reasonKeptExistenceUnanswerable event.Reason = "ExternalResourceKeptExistenceUnanswerable"
	reasonCannotResolveRefs         event.Reason = "CannotResolveResourceReferences"
	// reasonCreateOutcomeUnresolved and reasonDeletionWaitsOnCreateOutcome (#140): one Warning per
	// TRANSITION into the Ready reason of the same name, not per pass. Same strings as the condition
	// reasons so a harness correlates them; distinct from reasonCreateOutcomePending (the transient
	// stream) and reasonCannotInitialize, so each is its own throttled-recorder stream and the first
	// event of a transition is never suppressed by an earlier, different one.
	reasonCreateOutcomeUnresolved      event.Reason = "CreateOutcomeUnresolved"
	reasonDeletionWaitsOnCreateOutcome event.Reason = "DeletionWaitsOnCreateOutcome"
	reasonCannotObserve                event.Reason = "CannotObserveExternalResource"
	// reasonCannotDetermineVerbs: a VerbDeclarer handler returned an error, so the pass could not decide (D8).
	reasonCannotDetermineVerbs event.Reason = "CannotDetermineDeclaredVerbs"
	// reasonAbsentUnderPolicy is the management policy `observe` meeting an absent external resource
	// (#110). It is NOT reasonCannotObserve: that reason is the generic observe ERROR (a transport
	// failure, a 5xx, a handler's "created but no identifier recorded, it may exist unreferenced"),
	// and this is a declaration the operator made, which an alert must be able to tell apart.
	reasonAbsentUnderPolicy event.Reason = "ExternalResourceAbsentUnderPolicy"
	reasonCannotCreate      event.Reason = "CannotCreateExternalResource"
	reasonCannotDelete      event.Reason = "CannotDeleteExternalResource"
	// reasonReconcileDeferred: the rate-limit governor declined this pass. Normal, not Warning —
	// nothing is wrong with the resource, and a Warning would page someone over a server's quota.
	reasonReconcileDeferred   event.Reason = "ReconcileDeferred"
	reasonCannotPublish       event.Reason = "CannotPublishConnectionDetails"
	reasonCannotUnpublish     event.Reason = "CannotUnpublishConnectionDetails"
	reasonCannotUpdate        event.Reason = "CannotUpdateExternalResource"
	reasonCannotUpdateManaged event.Reason = "CannotUpdateManagedResource"
	reasonCannotSetConditions event.Reason = "CannotSetConditions"
	reasonCannotFetchManaged  event.Reason = "CannotFetchManagedResource"

	reasonDeleted event.Reason = "DeletedExternalResource"
	reasonCreated event.Reason = "CreatedExternalResource"
	reasonUpdated event.Reason = "UpdatedExternalResource"
	reasonPending event.Reason = "PendingExternalResource"
)

// Event actions.
const (
	actionProcessEvent            event.Action = "ProcessEvent"
	actionCreateEvent             event.Action = "CreateEvent"
	actionUpdateEvent             event.Action = "UpdateEvent"
	actionDeleteEvent             event.Action = "DeleteEvent"
	actionObserveEvent            event.Action = "ObserveEvent"
	actionCreateExternalResource  event.Action = "CreateExternalResource"
	actionUpdateExternalResource  event.Action = "UpdateExternalResource"
	actionDeleteExternalResource  event.Action = "DeleteExternalResource"
	actionObserveExternalResource event.Action = "ObserveExternalResource"

	actionFetchManagedResource  event.Action = "FetchManagedResource"
	actionUpdateManagedResource event.Action = "UpdateManagedResource"
)

// Error strings.
const (
	errGetManaged               = "cannot get managed resource"
	errUpdateManagedAnnotations = "cannot update managed resource annotations"
	// errCreateIncomplete is the operator's whole instruction set for an unanswerable existence check
	// on an object whose management decision allows Delete (otherwise errCreateIncompleteNoDelete, whose
	// deletion clause is true for it),
	// so it says the three things that cost a consumer 58 minutes of a hung `kubectl delete` (#107):
	// deletion waits on it too; it clears BY ITSELF on the first resync whose check answers (the gate
	// returns nil and the object is re-examined every resync); and the ways out are only for a check
	// that does not answer, after verifying the external resource. Orphan-and-delete comes first: removing
	// the annotation creates at once, which can cost money or duplicate. Diego, 2026-11-17: the gate
	// keeps blocking, and once the cause is solved nothing needs a human.
	//
	// Needle: "checked again on every resync". Consumer fleets match on it, in source (grep) and in emitted
	// messages. Keep it inside ONE string literal: a source grep cannot match across a `+`, so moving
	// a line break through it breaks consumers' source checks while the emitted string is unchanged
	// (pinned by TestConsumerNeedlesStayInOneLiteral, #151). A rewording that removes or moves it
	// must be announced in the release notes.
	errCreateIncomplete = "cannot determine creation result; reconciliation and deletion both wait for it, and it is checked again on every resync, " +
		"clearing by itself once the existence check answers for this object. If it does not, first verify at the external system that the resource does NOT exist. " +
		"Then, if the object is not wanted any more, set " + meta.AnnotationKeyDeletionPolicy + ": " + meta.DeletionPolicyOrphan + " and delete it: " +
		"it is released without another call to the external system, and whatever exists there is kept. " +
		"If it is still wanted, remove the " + meta.AnnotationKeyExternalCreatePending + " annotation: that enqueues a create immediately, a duplicate if the resource exists"
	// errCreateIncompleteNoDelete is errCreateIncomplete for an object whose management decision does NOT
	// allow Delete (a management policy without delete, or an API that declares no delete verb). For
	// that object the deletion clause of errCreateIncomplete is false: the verb gate releases the
	// finalizer at once, before the create outcome is looked at, and keeps the external resource
	// (Warning DeleteNotDeclared). Everything else is byte-identical, including the needle, which sits in
	// ONE literal here too (TestConsumerNeedlesStayInOneLiteral). Chosen by createIncompleteMessage.
	errCreateIncompleteNoDelete = "cannot determine creation result; reconciliation waits for it (deleting this object releases it immediately and keeps the external resource, because its management policy or API declares no delete), and it is checked again on every resync, " +
		"clearing by itself once the existence check answers for this object. If it does not, first verify at the external system that the resource does NOT exist. " +
		"Then, if the object is not wanted any more, delete it. " +
		"If it is still wanted, remove the " + meta.AnnotationKeyExternalCreatePending + " annotation: that enqueues a create immediately, a duplicate if the resource exists"
	// errCreatePendingUndetermined is the MARKED counterpart of errCreateIncomplete, and it exists
	// because that string's remediation is destructive for exactly the case a handler marks transient:
	// it tells an operator to remove the create-pending annotation, which hands the resource back to a
	// reconciler that will create it again. For a refusal the handler has declared transient, the
	// correct instruction is to do nothing. Deliberately names no annotation and asks for no action.
	errCreatePendingUndetermined = "a create is pending: its outcome could not be determined on this pass and is checked again; reconciliation and deletion wait until it is known"
	// errCreatePendingUndeterminedNoDelete is errCreatePendingUndetermined for an object that may not be
	// deleted (see errCreateIncompleteNoDelete): deletion does not wait.
	errCreatePendingUndeterminedNoDelete = "a create is pending: its outcome could not be determined on this pass and is checked again; reconciliation waits until it is known (deleting this object releases it immediately and keeps the external resource, because its management policy or API declares no delete)"
	// errCreateUnanswerable is errCreateIncomplete for a check the handler has declared can NEVER answer
	// (#119). "Clearing by itself" would be false here, so it says so, and names the two ways out
	// instead. Removing the annotation is the destructive one, so it comes with its precondition.
	//
	// Needle: "and never will". Consumer fleets match on it, in source (grep) and in emitted
	// messages. Keep it inside ONE string literal: a source grep cannot match across a `+`, so moving
	// a line break through it breaks consumers' source checks while the emitted string is unchanged
	// (pinned by TestConsumerNeedlesStayInOneLiteral, #151). A rewording that removes or moves it
	// must be announced in the release notes.
	errCreateUnanswerable = "cannot determine creation result, and never will: the existence check can never answer for this object, so reconciliation waits; " +
		"to recover, verify by hand whether the external resource exists and then remove the " + meta.AnnotationKeyExternalCreatePending +
		" annotation, or delete this object (the external resource is then kept, not deleted)"
	errReconcileConnect          = "connect failed"
	errReconcileObserve          = "observe failed"
	errReconcileDeclaredVerbs    = "cannot determine the verbs the external API declares"
	errReconcileCreate           = "create failed"
	errReconcileUpdate           = "update failed"
	errReconcileDelete           = "delete failed"
	errExternalResourceNotExist  = "external resource does not exist"
	errCreateOrUpdateSecret      = "cannot create or update connection secret"
	errUpdateManaged             = "cannot update managed resource"
	errUpdateManagedStatus       = "cannot update managed resource status"
	errResolveReferences         = "cannot resolve references"
	errUpdateCriticalAnnotations = "cannot update critical annotations"
)

// externalCreateRecoveryGracePeriod bounds how long after an external Create attempt the
// incomplete-create recovery keeps waiting for the resource to become observable before it
// concludes the create never landed and recreates. It guards against duplicating a resource that
// DID get created but is not yet visible in an eventually-consistent external API.
//
// This is the DEFAULT. A controller's window is Options.ExternalCreateRecoveryGracePeriod, resolved
// into Controller.createRecoveryGrace; the decision path reads that, never this (#137).
const externalCreateRecoveryGracePeriod = 2 * time.Minute

// maxExternalCreateRecoveryGracePeriod is the longest Options.ExternalCreateRecoveryGracePeriod New
// accepts. A deletion waits out the window before Delete runs, so an unbounded value is an
// undeletable object by configuration.
const maxExternalCreateRecoveryGracePeriod = 24 * time.Hour

// externalCreateRecoveryReobserveInterval is how soon to re-observe while still within the grace
// period. A var (not const) only so tests can drive the requeue without a real delay.
var externalCreateRecoveryReobserveInterval = 15 * time.Second

// externalResourceExists answers whether the external resource exists, for incomplete-create
// recovery only.
//
// It prefers an ExistenceChecker when the client implements one, because that is the narrow
// question recovery needs. Observe is the fallback, and it is a poor proxy: it also reports
// convergence, so a client whose Observe does repair work (a helm reconcile, say) returns an error
// whenever convergence fails — for reasons that say nothing about whether the create landed.
// Recovery then treats that as "cannot determine the result" and refuses forever, which wedges the
// resource and stops the reconcile that would have fixed the convergence failure in the first
// place. See ExistenceChecker for the case that motivated this.
func (c *Controller) externalResourceExists(ctx context.Context, el *unstructured.Unstructured) (bool, error) {
	if c.externalClient == nil {
		return false, errors.New("no external client registered")
	}

	if checker, ok := c.externalClient.(ExistenceChecker); ok {
		return checker.Exists(ctx, el)
	}

	obs, err := c.externalClient.Observe(ctx, el)
	if err != nil {
		return false, plainErrorOutsideObserve(err)
	}
	return obs.ResourceExists, nil
}

func (c *Controller) recordMetric(evt ctrlevent.Event, operation string, err error) {
	result := "success"
	if err != nil {
		result = "error"
	}

	reconcileTotal.WithLabelValues(
		evt.ObjectRef.Kind,
		evt.ObjectRef.Namespace,
		result,
	).Inc()
}

// statusConflict reports a pass that ended because its status write lost a race to a newer write
// (tools.ErrStatusConflict, core-provider#359). It is NOT a failure. The pass computed its status
// from a read the conflict proved stale, so the right response is to recompute, not to record an
// error. It is handled like a deferral: no ReconcileError, no event, no failure metric, no
// maxRetries budget spent, and a prompt requeue so the next pass reads the newer write.
func statusConflict(err error) bool { return errors.Is(err, tools.ErrStatusConflict) }

// statusConflictRequeue is how soon a pass that lost a status race runs again. Short, because nothing
// is wrong: the object just changed under it.
const statusConflictRequeue = time.Second

// passOutcome is how a pass is COUNTED, which is a separate question from how it is requeued.
type passOutcome int

const (
	outcomeSuccess passOutcome = iota
	outcomeDeferred
	outcomeStatusConflict
	outcomeFailure
)

// classifyOutcome decides which metric a pass increments. A DEFERRAL IS A REQUEUE-AFTER, NOT A
// FAILURE: counting it as one would show a failure spike on every dashboard for as long as a server
// is rate-limiting us, telling an operator things are breaking when nothing is. Extracted from
// runWorker so the decision is testable without a running worker.
func classifyOutcome(err error) passOutcome {
	var deferred *ratelimit.DeferredError
	var again *requeueAfter
	switch {
	case err == nil:
		return outcomeSuccess
	case errors.As(err, &deferred), errors.As(err, &again):
		return outcomeDeferred
	case statusConflict(err):
		return outcomeStatusConflict
	default:
		return outcomeFailure
	}
}

func (c *Controller) runWorker(ctx context.Context) {
	// Generate unique worker ID for tracking
	workerID := fmt.Sprintf("worker-%d", time.Now().UnixNano()%10000)

	for c.processNext(ctx, workerID) {
	}
}

// acquireLocal takes a local capacity slot, waiting for one. It waits on the context Run was given,
// not on ctx: reconcileCtx stays live through a drain, so a worker with no slot would hang the drain.
func (c *Controller) acquireLocal() (func(), bool) {
	gate, ok := c.governor.(ratelimit.LocalGate)
	if !ok {
		return func() {}, true
	}
	runCtx := c.runCtx
	if runCtx == nil {
		runCtx = context.Background()
	}
	return gate.AcquireLocal(runCtx)
}

// sharedLocal reports whether the governor is shared with other controllers (ratelimit.Options.Shared),
// in which case the local slot is taken after the pop rather than before.
func (c *Controller) sharedLocal() bool {
	g, ok := c.governor.(ratelimit.SharedLocalGate)
	return ok && g.SharedLocal()
}

// processNext runs one item, holding a local slot until it is done, on every path out. It reports
// whether the worker should carry on.
//
// WHEN THE SLOT IS TAKEN depends on who else uses the governor. Owned by this controller alone, the
// slot is taken BEFORE the pop (#72: low capacity then behaves like fewer workers, and the queue's
// order is the order work runs in). Shared with other controllers (a cdc pool, core-provider#561), it
// is taken AFTER the pop, with the item in hand: before it, this controller's idle worker would hold a
// slot another controller with a backlog needs. The item is never requeued while it waits.
func (c *Controller) processNext(ctx context.Context, workerID string) bool {
	shared := c.sharedLocal()
	release := func() {}
	if !shared {
		r, ok := c.acquireLocal()
		if !ok {
			c.logger.Info("Shutting down worker", "workerID", workerID)
			return false
		}
		release = r
	}
	defer func() { release() }()

	obj, priority, shutdown := c.queue.GetWithPriority()
	if shutdown {
		c.logger.Info("Shutting down worker", "workerID", workerID)
		return false
	}

	ev, ok := obj.(ctrlevent.Event)
	if !ok {
		c.queue.Forget(obj)
		c.queue.Done(obj)
		runtimeUtil.HandleError(fmt.Errorf("unexpected object in queue: %v", obj))
		if c.metrics != nil {
			c.metrics.AddReconcileInFlight(-1)
		}
		return true
	}

	if shared {
		r, ok := c.acquireLocal()
		if !ok {
			// Shutting down while waiting: the item goes back, so a drain that is cancelled before
			// the queue shuts down loses nothing.
			c.queue.AddWithOpts(priorityqueue.AddOpts{Priority: priority}, ev)
			c.queue.Done(ev)
			c.logger.Info("Shutting down worker", "workerID", workerID)
			return false
		}
		release = r
	}

	if c.metrics != nil {
		c.metrics.AddReconcileInFlight(1)
	}

	// Start timing for processing
	processingStartTime := time.Now()
	queueLength := c.queue.Len()

	// Calculate queue wait time
	var queueWaitDuration time.Duration
	if !ev.QueuedAt.IsZero() {
		queueWaitDuration = processingStartTime.Sub(ev.QueuedAt)
		if c.metrics != nil {
			c.metrics.RecordQueueWaitDuration(ctx, queueWaitDuration)
		}
	}

	traceId, err := shortid.Generate()
	if err != nil {
		runtimeUtil.HandleError(fmt.Errorf("cannot generate trace ID: %v", err))
		c.queue.Done(ev)
		c.finishPass(nil, ev, priority) // this event gets no pass, so the next resync may queue one
		if c.metrics != nil {
			c.metrics.AddReconcileInFlight(-1)
		}
		return true
	}
	ctx = contextutils.BuildContext(ctx, contextutils.WithLogger(c.logger), contextutils.WithTraceId(traceId))

	// ONE PASS PER OBJECT (#62). Another worker already holds this object, so park the event; it is
	// requeued when that pass ends. Its `items` digest stays stored while parked, so further events
	// of the same type keep deduplicating against it. Claimed here, after every early `continue`
	// above, so no path leaves an object held.
	if !c.objects.begin(ev, priority) {
		c.queue.Done(ev)
		if c.metrics != nil {
			c.metrics.AddReconcileInFlight(-1)
		}
		return true
	}
	changed := c.beginPass(ev)
	job := ev
	if changed {
		job.PostWrite = false // a look after a write only confirms, and a change has to be acted on
	}
	err = c.processItem(withChange(ctx, changed), job)

	// End timing and calculate durations
	processingEndTime := time.Now()
	processingDuration := processingEndTime.Sub(processingStartTime)

	var totalDuration time.Duration
	if !ev.QueuedAt.IsZero() {
		totalDuration = processingEndTime.Sub(ev.QueuedAt)
	} else {
		totalDuration = processingDuration
	}
	if c.metrics != nil {
		c.metrics.RecordQueueWorkDuration(ctx, processingDuration)
		c.metrics.RecordReconcileDuration(ctx, totalDuration)
		switch classifyOutcome(err) {
		case outcomeSuccess:
			c.metrics.IncReconcileSuccess(ctx)
		case outcomeDeferred, outcomeStatusConflict:
			c.metrics.IncReconcileRequeueAfter(ctx)
		default:
			c.metrics.IncReconcileFailure(ctx)
			c.metrics.IncReconcileErrorRequeue(ctx)
		}
	}

	// Enhanced debug logging
	c.logger.WithValues(
		"kind", ev.ObjectRef.Kind,
		"apiVersion", ev.ObjectRef.APIVersion,
		"name", ev.ObjectRef.Name,
		"namespace", ev.ObjectRef.Namespace,
		"queuedAt", ev.QueuedAt,
		"traceId", contextutils.TraceId(ctx, false),
	).Debug("Event processed",
		"priority", priority,
		"type", ev.EventType,
		"queueWaitTime", queueWaitDuration.String(),
		"processingTime", processingDuration.String(),
		"totalTime", totalDuration.String(),
		"success", err == nil,
		"workerID", workerID,
		"queueLength", queueLength,
	)

	// FORGET ON SUCCESS ONLY (#51). Forget is how a limiter is told "this item recovered"; it
	// deletes the item's failure record. Calling it unconditionally told the limiter that EVERY
	// item was healthy, including the one that had just failed, and requeueFailed reads
	// NumRequeues immediately afterwards:
	//
	//	NumRequeues(obj) >= maxRetries   was 0 >= maxRetries on every pass, never true,
	//	                                 so the drop NEVER fired and an unprocessable event
	//	                                 was retried forever with maxRetries configured and
	//	                                 silently ignored
	//	When(obj)                        also saw a zero count, so the builder default's
	//	                                 exponential never climbed past its 3s base
	//
	// Both of this repo's in-house consumers were immune by accident rather than design: the
	// cdc and rest-dynamic-controller override with NewExponentialTimedFailureRateLimiter,
	// whose Forget only deletes after 2*maxDelay of idleness, so an unconditional Forget right
	// after processing is a no-op for an actively-retrying item. Anything on the builder
	// default was affected.
	//
	// NOT MOVED AFTER finishPass, which is the fix that looks complete and is not: the
	// NumRequeues check would then be correct while the count was still wiped afterwards, so
	// the NEXT pass would start from zero and the backoff half would stay broken.
	if err == nil {
		c.queue.Forget(ev)
	}
	c.queue.Done(ev)
	c.finishPass(err, ev, priority)
	for _, p := range c.objects.end(ev) {
		c.requeueParked(p)
	}
	if c.metrics != nil {
		c.metrics.AddReconcileInFlight(-1)
	}
	return true
}

// finishPass releases ev's mark at the end of its pass and queues what has to follow: a retry after err, and
// one more pass if the object was changed meanwhile. The queue must be done with ev.
//
// The mark can be another event's, which still waits, when ev was queued without one. It stays, and the retry
// is queued beside it: the waiting one can be a periodic look minutes away, and the retry has its own delay
// and budget. A change that waits needs no retry beside it, its pass comes at once.
func (c *Controller) finishPass(err error, ev ctrlevent.Event, priority int) {
	c.marksMu.Lock()
	defer c.marksMu.Unlock()
	dig, m, ok := c.mark(ev)
	own := ok && m.event == ev
	if ok && !own && m.changed {
		return
	}
	if own {
		c.items.Delete(dig)
	}
	again := own && m.next != ctrlevent.Event{}
	changed := own && m.changed || again
	if changed {
		priority = HighPriority
	}
	if err != nil {
		c.requeueFailed(err, ev, priority, changed)
	}
	if again && !errors.Is(err, errLeftSelector) {
		c.queueChangeLocked(c.queue, m.next)
	}
}

// requeue queues ev again after a wait. Callers hold marksMu and have released ev's mark.
func (c *Controller) requeue(ev ctrlevent.Event, changed bool, wait waitKind, o priorityqueue.AddOpts) {
	m := markOf(ev)
	m.changed, m.wait = changed, wait
	c.items.LoadOrStore(ctrlevent.DigestForEvent(ev), m)
	c.queue.AddWithOpts(o, ev)
}

// requeueFailed queues the retry of a pass that returned err. Callers hold marksMu.
func (c *Controller) requeueFailed(err error, obj ctrlevent.Event, priority int, changed bool) {
	// core-provider#533: an object that left this controller's selector mid-pass belongs to another
	// controller now. Requeueing would only fetch it again and drop it then; forget it here.
	if errors.Is(err, errLeftSelector) {
		c.queue.Forget(obj)
		return
	}

	// A DEFERRAL IS HANDLED FIRST, AHEAD OF THE maxRetries CHECK, and differently from a failure in
	// every respect that matters:
	//
	//	delay      the governor's — the server's own deadline when throttled, a short jitter when we
	//	           are merely at capacity — never the failure limiter's exponential
	//	limiter    NOT rate-limited. AddRateLimited would count the deferral toward NumRequeues and
	//	           grow the item's backoff, so a global condition ("the endpoint is busy") would
	//	           inflate a per-item one ("this item is failing") and could even hit maxRetries
	//	           and DROP an event that had nothing wrong with it
	//	priority   kept, so a deferred high-priority event is not demoted by being deferred
	//	Forget     not called by runWorker, because err is non-nil (#52), so a deferral leaves the
	//	           item's genuine failure history exactly as it found it
	// A PLANNED REQUEUE (#104): the pass asked to be run again after a delay, which is not a failure.
	// Not rate-limited and not counted toward NumRequeues, like a deferral.
	var again *requeueAfter
	if errors.As(err, &again) {
		if !changed {
			priority = again.priority
		}
		c.requeue(obj, changed, pauseWait, priorityqueue.AddOpts{After: again.after, Priority: priority})
		return
	}

	var deferred *ratelimit.DeferredError
	if errors.As(err, &deferred) {
		c.requeue(obj, changed, limitWait, priorityqueue.AddOpts{After: deferred.After, Priority: priority})
		return
	}

	// A LOST STATUS RACE IS REQUEUED QUIETLY, also ahead of the maxRetries check, for the same reasons
	// as a deferral: it says nothing about the item, so it must not grow the item's backoff or spend
	// its retry budget (core-provider#359).
	if statusConflict(err) {
		c.requeue(obj, changed, pauseWait, priorityqueue.AddOpts{After: statusConflictRequeue, Priority: priority})
		return
	}

	if c.queue.NumRequeues(obj) >= c.maxRetries {
		c.logger.WithValues("retries", c.queue.NumRequeues(obj), "queueLenght", c.queue.Len()).Debug("dropping event out of the queue, max retries reached", "error", err.Error())
		return
	}

	c.logger.WithValues(
		"retries", c.queue.NumRequeues(obj),
		"kind", obj.ObjectRef.Kind,
		"apiVersion", obj.ObjectRef.APIVersion,
		"name", obj.ObjectRef.Name,
		"namespace", obj.ObjectRef.Namespace).
		Debug("handling event, requequeing", "error", err)
	c.requeue(obj, changed, pauseWait, priorityqueue.AddOpts{
		RateLimited: true, // Always rate limit retries to avoid overwhelming the controller
		Priority:    priority,
	})
}

func (c *Controller) processItem(ctx context.Context, obj interface{}) (err error) {
	lg := contextutils.Logger(ctx).WithValues("traceId", contextutils.TraceId(ctx, false))

	evt, ok := obj.(ctrlevent.Event)
	if !ok {
		lg.Warn("Unexpected event in queue, skipping", "object", obj)
		return nil
	}

	lg = lg.WithValues(
		"kind", evt.ObjectRef.Kind,
		"apiVersion", evt.ObjectRef.APIVersion,
		"name", evt.ObjectRef.Name,
		"namespace", evt.ObjectRef.Namespace,
		"queuedAt", evt.QueuedAt,
	)

	ctx = contextutils.BuildContext(ctx, contextutils.WithLogger(lg))
	traceKey := types.NamespacedName{Namespace: evt.ObjectRef.Namespace, Name: evt.ObjectRef.Name}
	el, err := c.fetch(ctx, evt.ObjectRef, false)
	if errors.Is(err, errLeftSelector) {
		lg.Info("Not acting on an object that left this controller's label selector after its event was queued", "reason", err.Error())
		return nil
	}
	if err != nil {
		lg.Debug("Cannot fetch managed resource", "err", err) // This is returned as debug as debug info. This can occur normally if the resource was deleted.
		if apierrors.IsNotFound(err) {
			// The object is gone: its trace memo entry goes with it, tracing on or off (#77).
			c.traces.forget(traceKey)
			c.recheckPending.Delete(ref2key(evt.ObjectRef))
			c.pauseEnds.Delete(ref2key(evt.ObjectRef))
		}
		// if the object is not found, we will not retry to process it and we not throw an error
		return nil
	}

	// Events name an object; another one can take the name while this pass runs. What the pass decides from
	// el it does only to the object with this UID (startOver).
	uid := el.GetUID()

	// The reconcile root (#77, plumbing tracecontext, provider-runtime's D8). Every pass is a NEW
	// root, linked to el's krateo.io/traceparent when it carries one; only the first act for a new
	// value joins the upstream trace (beginAct around Create/Update/Delete, or the handler's
	// StartAct inside Observe). With tracing off the
	// tracer is nil: nothing starts, and the inbound context is kept for InjectTraceparent only. The
	// deferred RecordSpanError reads the named return value.
	tracer := c.reconcileTracer()
	decision := c.traces.decide(tracer != nil, traceKey, el, time.Now(), tracecontext.DefaultContinueWindow)
	traceObj := tracecontext.Object{Kind: el.GetKind(), Name: el.GetName(), Namespace: el.GetNamespace()}
	ctx, span := tracecontext.StartReconcile(ctx, tracer, traceObj, decision, time.Now())
	if len(c.spanAttrs) > 0 {
		span.SetAttributes(c.spanAttrs...) // which controller (Options.SpanAttributes)
	}
	pass := offPass
	if tracer != nil {
		pass = &tracePass{tracer: tracer, span: span, d: decision, obj: traceObj, key: traceKey, uid: el.GetUID(), memo: &c.traces, c: c, target: el}
	}
	ctx = withTracePass(ctx, pass)
	defer func() {
		spanErr := err
		var again *requeueAfter
		if errors.As(err, &again) {
			spanErr = nil // a planned requeue is not an error on the trace
		}
		telemetry.RecordSpanError(span, spanErr)
		span.End()
	}()

	if meta.IsPaused(el) {
		// #78. The root is still emitted, because the controller IS alive; the shared event is what
		// tells a paused object from a freshly reconciled one in the traces (the same bytes
		// provider-runtime records).
		pass.event(tracecontext.EventReconcilePaused)
		log := lg.WithValues("annotation", meta.AnnotationKeyReconciliationPaused)

		log.Debug("Reconciliation is paused via the pause annotation")
		// RECORDED ON THE TRANSITION ONLY (#141). Normal events are no longer throttled, and a paused
		// object is re-reconciled on every resync and update event, so an unguarded event would be
		// one per paused object per pass. The guard reads `el` as fetched for this pass, BEFORE the
		// status write below.
		pausedReadyCond, pausedStamp := pausedReady(el)
		if !pausedAlreadyRecorded(el, pausedReadyCond) {
			c.recordEvent(el, event.Normal(reasonReconciliationPaused, actionProcessEvent, "Reconciliation is paused via the pause annotation"))
		}
		// BOTH conditions (core-provider#241). ReconcilePaused sets only Synced, so Ready kept
		// whatever the handler wrote before the pause — measured on krateo-057 as
		// Ready=True/Available sitting beside Synced=False/ReconcilePaused on a composition carrying
		// krateo.io/paused. A consumer reading Ready could not tell a paused resource from a
		// converging one, and 66 of 185 compositions on one production estate are in that state.
		//
		// This is the one place the runtime speaks for Ready. Elsewhere a handler owns the types it
		// returns and the runtime owns only Synced — but here the runtime short-circuits BEFORE
		// calling the handler, so there is no verdict to defer to and nothing else can refresh Ready.
		//
		// ReadyPaused keeps Status=True deliberately: a paused resource is still available, it is
		// merely not converging. Flipping it to False would make a deliberate pause look like an
		// outage and could stall every dependent — that is the verdict change #241 leaves open, and
		// it is not this.
		//
		// EXCEPT while a spec change is pending behind the pause (core-provider#831): then Ready is
		// Unknown/ReconcilePaused and status.observedGeneration is stamped IN THIS SAME PATCH, so a
		// reader that trusts Ready once observedGeneration == generation reads "not yet judged" and
		// not a True about the old spec. See pausedReady.
		readyCond := pausedReadyCond
		if pausedStamp > 0 {
			readyCond = stampedReady(readyCond, pausedStamp)
		}
		err = setConditions(el, condition.ReconcilePaused(), readyCond)
		if err != nil {
			log.Error(err, "Cannot set condition")
			c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
			return err
		}
		// THE ANNOTATIONS STAMP (judged-annotations contract, rule 2b): the pause writes a Ready on
		// BOTH branches (True kept, or Unknown while a spec change is pending), so it stamps under the
		// #836 rule. `el` is the object this pass fetched and judged (the pause was decided from its
		// annotations) and nothing re-fetches it before the write, so its digest is the judged one.
		pauseOpts := tools.UpdateOptions{
			Pluralizer:                c.pluralizer,
			DynamicClient:             c.dynamicClient,
			ObservedGeneration:        pausedStamp,
			ObservedAnnotationsDigest: judgedDigest(el),
			WritesReady:               true,
			ConditionTypes:            readySyncedTypes, // ReconcilePaused's Synced and the pause's Ready
		}
		el, err := tools.PatchStatusConditions(ctx, el, pauseOpts)
		if err != nil {
			log.Error(err, "Cannot update status")
			c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateExternalResource, err))
			return err
		}
		// if the pause annotation is removed, we will have a chance to reconcile again and resume
		// and if status update fails, we will reconcile again to retry to update the status
		return nil
	}

	// A PASS THAT IS NOT SHORT-CIRCUITED BY THE PAUSE retracts a Ready the runtime wrote itself and
	// nobody re-derived (retract.go, unstructured-runtime#172). Its status writes carry the reset;
	// this covers the pass that makes none.
	ctx, writes := withStatusWrites(ctx)
	defer func() { c.retractUnwritten(ctx, evt.ObjectRef, writes) }()

	// THE HANDLER'S DECLARED VERBS (#110, D8), asked ONCE for this pass and object, here: after the
	// pause short-circuit (a paused pass acts on nothing, so it has nothing to decide) and before the
	// first decision that reads them. Every later management decision in the pass (the orphan release
	// below, the dispatch gate, handleObserve's reporting) is made from this one answer through the
	// context, so there is no second asker to disagree with it. A handler that is not a VerbDeclarer
	// answers nil, which is "no verb information": today's behaviour.
	//
	// AN ERROR MEANS THE PASS CANNOT DECIDE, and it acts on nothing: no create, update, delete or
	// finalizer release. It must never fall through as nil (every verb allowed) or as empty (every
	// verb refused): either would let a handler that merely failed to look decide a deletion. Only
	// Synced is written, as handleObserve does for a failed Observe, so a reader sees the error
	// beside whatever Ready last said instead of nothing.
	declared, derr := c.askDeclaredVerbs(ctx, el)
	if derr != nil {
		lg.Error(derr, "Cannot determine the verbs the external API declares; acting on nothing this pass")
		c.recordEvent(el, event.Warning(reasonCannotDetermineVerbs, actionProcessEvent, derr))
		wrapped := errors.Wrap(derr, errReconcileDeclaredVerbs)
		if serr := setConditions(el, condition.ReconcileError(wrapped)); serr != nil {
			lg.Error(serr, "Cannot set condition")
			c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, serr))
		} else if _, perr := c.patchStatus(ctx, el, tools.UpdateOptions{
			Pluralizer:     c.pluralizer,
			DynamicClient:  c.dynamicClient,
			ConditionTypes: syncedTypes,
		}); perr != nil {
			lg.Error(perr, "Cannot update status")
			c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, perr))
		}
		return derr
	}
	ctx = withDeclaredVerbs(ctx, declared)
	mgmt := decisionFor(ctx, el)

	// If managed resource has a deletion timestamp and a deletion policy of
	// Orphan, we do not need to observe the external resource before attempting
	// to remove finalizer. The same release serves a verb the API does not declare (D8): the
	// external resource is kept, and Why(Delete) says whose decision that was.
	if meta.WasDeleted(el) && !mgmt.May(managementpolicy.Delete) {
		log := lg.WithValues("deletion-timestamp", el.GetDeletionTimestamp())
		deleteNotDeclared := mgmt.Why(managementpolicy.Delete) == managementpolicy.NotDeclared

		if slices.Contains(el.GetFinalizers(), finalizerName) {
			meta.RemoveFinalizer(el, finalizerName)
			el, err = tools.Update(ctx, el, tools.UpdateOptions{
				Pluralizer:    c.pluralizer,
				DynamicClient: c.dynamicClient,
			})
			if err != nil {
				log.Error(err, "Cannot remove finalizer")
				c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
				return err
			}
			tracePassFrom(ctx).forget() // the finalizer is gone, and the memo entry with it (#77)
			if deleteNotDeclared {
				// Once, with the release: a pass that finds the finalizer already gone has nothing to say.
				c.recordEvent(el, event.Warning(event.Reason(managementpolicy.EventDeleteNotDeclared), actionDeleteExternalResource, errors.New(deleteNotDeclaredMessage)))
			}
		}
		// The policy is "do not touch the external resource", so this pass is DONE. Without this
		// return, execution falls through to the dispatch below with WasDeleted(el) still true —
		// and a pending delete is enqueued as EventType Delete (controller.go, UpdateFunc: "the
		// resource has a deletion timestamp but was not effectively deleted yet"). That lands in
		// handleDelete, whose fetch is a LIVE apiserver Get, and then calls externalClient.Delete:
		// the external resource is destroyed on the very pass that honoured the orphan policy.
		//
		// Whether it was destroyed depended on whether the object had already been reaped, which
		// is decided by finalizer MULTIPLICITY rather than by timing. Measured over 400 trials on
		// two apiserver versions (kind v1.35.0 and GKE v1.37.1, identical results):
		//
		//   orphan, this finalizer alone   0/160  — removing the last finalizer completes the
		//                                           deletion inside that same update request, so
		//                                           the fetch 404s and Delete is never reached
		//   orphan + any other finalizer   40/40  — the object survives our removal, the fetch
		//                                           succeeds, and the external resource is deleted
		//
		// No gradient and no window to widen: completely safe, or completely unsafe, decided by a
		// precondition nothing enforces. See krateo-platformops/unstructured-runtime#23.
		return nil
	}

	// If we started but never completed creation of an external resource we may
	// have lost critical information (e.g. an unpersisted external name). The
	// historically "safe" action was to refuse to proceed, but that refuses
	// forever: it permanently wedges the resource — and everything that depends
	// on it — whenever a create is interrupted before the success marker is
	// persisted (a process restart, an API timeout, a transient crash). Instead,
	// reconcile the create-tracking annotations against reality by observing the
	// external resource:
	//   - observe errors     => we genuinely cannot determine the result; keep the
	//                           conservative refuse so we never risk leaking.
	//   - resource is absent  => the create never landed; clear the pending marker
	//                           and proceed with a fresh create.
	//   - resource is present => the create actually succeeded but we lost the
	//                           success marker; record success and proceed.
	// RATE-LIMIT GATE (docs/design/rate-limit-governor.md). Here and only here, deliberately:
	//
	//   AFTER every path that makes no external call. The pause short-circuit and the Orphan
	//   finalizer release above talk only to the apiserver; gating them would delay a deletion
	//   with nothing to throttle.
	//   BEFORE the first call into the handler — externalResourceExists immediately below, then
	//   the handleObserve/Create/Update/Delete dispatch. Measured: all five of those entry points,
	//   plus the ExistenceChecker path, are reached ONLY from processItem, so this one gate covers
	//   every way into the handler. A gate at each call site would be five places to keep in step,
	//   and the plumbing dialguard enumeration showed what that costs: a check placed where a
	//   mechanism already existed covered two paths of five and looked complete.
	//
	// The AST guard in ratelimit_wiring_test.go fails if a handler call ever appears ahead of it.
	ctx, release, deferral := c.acquireRateLimit(ctx, el)
	if deferral != nil {
		return c.deferPass(ctx, el, deferral)
	}
	defer release()

	// "SAFE TO RETRY BLINDLY" IS TRUE ABOUT THE CREATE AND NOT ABOUT THE WORLD.
	//
	// ErrCreateNotCommitted's doc is right that a classified refusal is safe to retry: the vendor
	// refused, so nothing was created. What it cannot say is that nothing was created BY ANOTHER
	// ROUTE between the refusal and the retry. A consumer measured exactly that: a Keycloak policy
	// create was refused 404 "Realm not found"; the realm then appeared and Keycloak created its own
	// default policy with it; the retry 1.7 s later made a second one. 24 of 24 CRs duplicated, and
	// they then sat unrecoverable at "findby matched 2 or more items on the declared identifiers".
	//
	// SO THE NEGATIVE IS CONFIRMED HERE, and the block below is untouched. Stamping failed makes the
	// failure the newest marker, which is what suppresses the incomplete-create recovery -- and that
	// suppression is deliberate, so a classified refusal keeps retrying directly instead of waiting
	// out the recovery grace period or stopping where nothing can be observed. That intent is
	// preserved exactly: this adopts ONLY on a definite yes, and every other answer -- absent, or a
	// check that cannot answer -- falls through to the retry this already did.
	//
	// ADOPT RATHER THAN RETRY, on a yes. A second external resource cannot be withdrawn; a false
	// adoption is corrected by the next observe.
	//
	// TOP-LEVEL AND AFTER THE GATE, which the wiring test above requires: an external-client call
	// from inside a handler would reach the endpoint without passing acquireRateLimit.
	if !meta.ExternalCreateIncomplete(el) && meta.ExternalCreateRefusedUnconfirmed(el) {
		if exists, obsErr := c.externalResourceExists(ctx, el); obsErr != nil {
			lg.Info("Create was refused and its absence cannot be confirmed; retrying as classified",
				"error", obsErr.Error())
		} else if !exists {
			// Per attempt, at Debug: off by default, so the per-retry volume exists only when asked
			// for, and not one-shot, because the residual duplicates are the LATER retries. The
			// refusal's own time says which refusal this confirm answered. The object's identity
			// (kind, apiVersion, name, namespace) is already on lg, as for the two outcomes below.
			lg.Debug("Create was refused and the external resource is still absent; retrying as classified",
				"createFailedAt", meta.GetExternalCreateFailed(el))
		} else if exists {
			lg.Info("Create was refused, but the external resource now exists; adopting it instead of creating again")
			meta.SetExternalCreateSucceeded(el, time.Now())
			c.noteOwnMarker(el, meta.AnnotationKeyExternalCreateSucceeded)
			if _, uerr := tools.Update(ctx, el, tools.UpdateOptions{
				Pluralizer:    c.pluralizer,
				DynamicClient: c.dynamicClient,
			}); uerr != nil {
				lg.Error(uerr, "Cannot update managed resource")
				c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, uerr))
				return uerr
			}
			return nil
		}
	}

	if meta.ExternalCreateIncomplete(el) {
		resourceExists, obsErr := c.externalResourceExists(ctx, el)

		if obsErr != nil {
			// obsErr REACHES ALL THREE CHANNELS, and it did not used to.
			//
			// It was assigned and then referenced exactly once, in the test above — a grep for it
			// returned two lines, the assignment and the `!= nil`. So every reason an existence
			// check can fail collapsed into one fixed sentence, in the log, the event AND the
			// condition. Found by the oasgen-provider session, read in source and confirmed here.
			//
			// WHY THAT IS WORSE THAN A MISSING %w. rest-dynamic-controller's Exists distinguishes
			// EIGHT reasons it cannot answer, each implying a different operator action:
			// observation delegated to a RESTAction, an async operation still in flight, a Pending
			// condition, a kind declaring no read verb, unresolved path parameters, a synthesised
			// 404 (a list that succeeded and matched nothing), a transport/5xx failure, and a
			// client-build failure. All eight arrived as errCreateIncomplete.
			//
			// And errCreateIncomplete's own remediation is "remove the annotation if it is safe to
			// proceed" — while the reason that would let anyone judge "if it is safe" was the thing
			// being discarded. This branch deliberately refuses to proceed so it can never leak a
			// resource; the refusal is right, and it was silent about why.
			//
			// The condition matters most of the three: charts and gates read a CR condition, not
			// our logs. It keeps the existing remediation advice and adds the cause.
			if statusConflict(obsErr) {
				lg.Debug("Status write lost a race to a newer write; requeueing to recompute", "error", obsErr.Error())
				return obsErr
			}

			// A MARKED REFUSAL IS TRANSIENT, AND MUST NOT GET CreateOutcomeUnknown.
			//
			// CreateOutcomeUnknown names a state a human must act on. A handler that has declared its
			// refusal transient is saying the opposite: the check could not answer on this pass and a
			// later one may. Applying the sticky reason to it tells an operator to intervene in
			// something that is about to resolve itself. See ExistenceUndetermined for why the handler
			// is the only layer that can make the distinction.
			//
			// THREE CHOICES HERE, AND EACH IS DELIBERATE:
			//
			// Ready=False/Creating -- the EXISTING reason and constructor, not a new one. It is
			// non-sticky, so the next pass replaces it freely; it is TRUE, because a create really is
			// pending behind this refusal; and core-provider's cdc already rolls it up as converging,
			// so no consumer table changes. Deliberately NOT ObserveFailed: that is Ready=Unknown,
			// which the cdc reads as unevaluated and rolls up HEALTHY -- a parent composition could go
			// Ready over a create nobody has confirmed.
			//
			// Synced=False/ReconcileError carrying the cause AND that a create is pending behind it.
			// A requeue with no condition change would leave whatever Ready held, which mid-create is
			// usually Creating already -- indistinguishable from healthy progress. The operator needs
			// to see the backend refusal; it is not an internal race like statusConflict above, which
			// is why this does not borrow that path's silent return.
			//
			// RETURNING THE ERROR, so the queue backs off and re-checks rather than spinning. A marked
			// refusal that never clears -- an async operation stuck forever -- therefore requeues
			// indefinitely with backoff, and the condition message is the only thing telling an
			// operator why. That is why the cause is named rather than summarised.
			//
			// The create-pending annotation is NOT touched: the create is still unresolved, and
			// clearing the marker here would hand the resource back to a reconciler that would
			// re-create it. That is the duplicate this whole branch exists to prevent.
			if IsExistenceUndetermined(obsErr) {
				// errCreatePendingUndetermined, NOT errCreateIncomplete. That string's remediation --
				// "remove the external-create-pending annotation if it is safe to proceed" -- is the
				// destructive intervention this branch exists to avoid, and putting it in the message for
				// a refusal the handler just called transient would instruct an operator to cause the
				// duplicate. The correct instruction here is to do nothing, so the text asks for nothing.
				if handled, eerr := c.escalateCreateOutcome(ctx, el, obsErr, fmt.Errorf("%s: %w", createPendingUndeterminedMessage(mgmt), obsErr), mgmt.May(managementpolicy.Delete), lg); handled {
					return eerr
				}
				wrapped := fmt.Errorf("%s: %w", createPendingUndeterminedMessage(mgmt), obsErr)
				lg.Info("Existence is undetermined on this pass and the handler declared it transient; "+
					"requeueing rather than reporting an unknown create outcome", "error", obsErr.Error())
				c.recordEvent(el, event.Warning(reasonCreateOutcomePending, actionProcessEvent, wrapped))

				if cerr := setConditions(el,
					condition.WithMessage(condition.Creating(), wrapped.Error()),
					condition.ReconcileError(wrapped),
				); cerr != nil {
					lg.Error(cerr, "Cannot set condition")
					c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, cerr))
					return cerr
				}
				if _, perr := c.patchStatus(ctx, el, tools.UpdateOptions{
					Pluralizer:     c.pluralizer,
					DynamicClient:  c.dynamicClient,
					ConditionTypes: readySyncedTypes,
					WritesReady:    true,
				}); perr != nil {
					lg.Error(perr, "Cannot update status")
					c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, perr))
					return perr
				}
				return wrapped
			}
			// PERMANENTLY UNANSWERABLE (#119, Diego 2026-11-21). The handler has declared that this
			// object's existence can never be checked (ExistenceUnanswerable). Two outcomes, by whether
			// the object is being deleted:
			//
			//   deleting: release the finalizer WITHOUT calling the handler's Delete. The external
			//   resource, if the create committed, could not be addressed for a Delete anyway, so it is
			//   kept and the event says so. This is what deletion-policy: orphan already produces; the
			//   difference is that nobody has to know to annotate first. Before, `kubectl delete` hung
			//   here for ever.
			//
			//   not deleting: stay stopped, exactly as for any unanswered check: the marker is kept and
			//   no create is retried, so no duplicate can be made. Only the message changes, because
			//   errCreateIncomplete's "clearing by itself" would be false.
			//
			// A transient or unmarked error does not reach here (Undetermined returns above) or keeps
			// the errCreateIncomplete path below: both wait.
			if IsExistenceUnanswerable(obsErr) {
				if meta.WasDeleted(el) {
					return c.releaseUnanswerableOnDelete(ctx, el, obsErr, lg)
				}
				wrapped := fmt.Errorf("%s: %w", errCreateUnanswerable, obsErr)
				lg.Warn(errCreateUnanswerable, "error", obsErr.Error())
				c.recordEvent(el, event.Warning(reasonCannotInitialize, actionProcessEvent, wrapped))
				// Its own reason, not CreateOutcomeUnknown (which now means only the incomplete,
				// checked-again state), and it does NOT go through escalateCreateOutcome: this is
				// already the terminal, human-needed state, so a marker age bound must not replace
				// it with the vaguer CreateOutcomeUnresolved. The message is unchanged.
				if cerr := setConditions(el,
					condition.CreateOutcomeUnanswerable(wrapped.Error()),
					condition.ReconcileError(wrapped),
				); cerr != nil {
					lg.Error(cerr, "Cannot set condition")
					c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, cerr))
					return cerr
				}
				if _, perr := c.patchStatus(ctx, el, tools.UpdateOptions{
					Pluralizer:     c.pluralizer,
					DynamicClient:  c.dynamicClient,
					ConditionTypes: readySyncedTypes,
					WritesReady:    true,
				}); perr != nil {
					lg.Error(perr, "Cannot update status")
					c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, perr))
					return perr
				}
				return nil
			}
			// #140: the unmarked refusal escalates the same way (after the bound, or at once while
			// deleting), and keeps its own return (nil: the resync re-checks).
			if handled, eerr := c.escalateCreateOutcome(ctx, el, obsErr, nil, mgmt.May(managementpolicy.Delete), lg); handled {
				return eerr
			}
			incompleteMsg := createIncompleteMessage(mgmt)
			wrapped := fmt.Errorf("%s: %w", incompleteMsg, obsErr)
			lg.Warn(incompleteMsg, "error", obsErr.Error())
			c.recordEvent(el, event.Warning(reasonCannotInitialize, actionProcessEvent, wrapped))

			err = setConditions(el,
				// #93: its own reason, carrying the cause and the remediation. A bare Creating read
				// like a healthy create in progress, while this refusal lasts until the existence
				// check succeeds or a human clears the marker.
				condition.CreateOutcomeUnknown(wrapped.Error()),
				condition.ReconcileError(wrapped),
			)
			if err != nil {
				lg.Error(err, "Cannot set condition")
				c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
				return err
			}

			el, err = c.patchStatus(ctx, el, tools.UpdateOptions{
				Pluralizer:     c.pluralizer,
				DynamicClient:  c.dynamicClient,
				ConditionTypes: readySyncedTypes,
				WritesReady:    true,
			})
			if err != nil {
				lg.Error(err, "Cannot update status")
				c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
				return err
			}

			return nil
		}

		// The existence question was answered: reconcile the create-tracking annotations with the
		// observed reality, then fall through to normal processing.
		// Which annotation mutation to apply, captured as a closure rather than applied here.
		// #28: the write below used to be a bare tools.Update on `el` — the object fetched BEFORE
		// externalResourceExists ran. That call falls through to the client's Observe when the
		// client does not implement ExistenceChecker, and a client whose Observe writes (the status
		// subresource is enough) bumps resourceVersion server-side. `el` is then stale, the write
		// conflicts, and because the error returns BEFORE the dispatch below, no Create/Update ever
		// runs: the resource stays external-create-pending forever and its spec is never pushed.
		// Measured on rest-dynamic-controller: 51 consecutive conflicts, 0 recoveries, in 20 minutes.
		//
		// The mutation must be re-applied to a FRESHLY FETCHED object on each attempt. Retrying the
		// stale `el` would succeed and clobber whatever the Observe just wrote, trading a wedge for
		// data loss — so a retry that reuses the object is worse than no retry at all.
		var mutate func(*unstructured.Unstructured)

		if resourceExists {
			mutate = func(o *unstructured.Unstructured) {
				meta.SetExternalCreateSucceeded(o, time.Now())
				c.noteOwnMarker(o, meta.AnnotationKeyExternalCreateSucceeded)
			}
		} else if meta.ExternalCreatePendingDuring(el, c.createRecoveryGrace) {
			// Confirm-the-negative before recreating: an external Create that DID land may not yet be
			// visible in an eventually-consistent external API. While the create attempt is still
			// within the recovery grace period, DO NOT clear the pending marker or recreate (that
			// would leak a duplicate external resource). Requeue to re-observe; once the resource
			// becomes visible we record success, and only once the grace period has fully elapsed is a
			// still-absent resource treated as a genuine miss to be recreated.
			lg.Info("incomplete external create: resource not yet observed, waiting out recovery grace period before recreating",
				"pendingAge", time.Since(meta.GetExternalCreatePending(el)).String(),
				"gracePeriod", c.createRecoveryGrace.String())
			// LowPriority: this is a patient background re-observe, not a user-urgent event — it must
			// not crowd out genuine user Update/Delete work during a mass restart-mid-create.
			//
			// RETURNED, NOT ENQUEUED HERE (#104). An enqueue from inside the pass stored no digest,
			// and could not usefully store one: it is this pass's own eventType+objectRef, which the
			// pass end releases (finishPass) right after this returns. So the waiting
			// key had no digest for its whole interval, and every dedup check against it passed.
			// finishPass requeues it after that, storing the digest first, as it does a retry.
			return &requeueAfter{after: externalCreateRecoveryReobserveInterval, priority: LowPriority}
		} else {
			mutate = func(o *unstructured.Unstructured) {
				meta.RemoveAnnotations(o, meta.AnnotationKeyExternalCreatePending)
				c.forgetOwnMarker(o, meta.AnnotationKeyExternalCreatePending)
			}
		}

		if rerr := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			fresh, ferr := c.fetch(ctx, evt.ObjectRef, false)
			if ferr != nil {
				return ferr
			}
			if fresh.GetUID() != uid {
				return startOver() // what was observed belongs to an object that is gone
			}
			mutate(fresh)
			updated, uerr := tools.Update(ctx, fresh, tools.UpdateOptions{
				Pluralizer:    c.pluralizer,
				DynamicClient: c.dynamicClient,
			})
			if uerr != nil {
				return uerr
			}
			el = updated
			return nil
		}); rerr != nil {
			if isRequeueAfter(rerr) {
				lg.Info("Another object has taken the name; starting over with it")
				return rerr
			}
			lg.Error(rerr, "Cannot reconcile external-create annotations after incomplete create")
			c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionProcessEvent, rerr))
			return rerr
		}
		lg.Info("Recovered from incomplete external create", "resourceExists", resourceExists)

		// The create this event asks for has already landed: the recovery just observed the
		// resource and recorded it as created. Dispatching the Create anyway calls the handler's
		// Create a second time, in the same pass that established it was not needed. This is
		// reached whenever a create's status write lost a race: the quiet requeue re-adds the
		// Create event unchanged, and the next pass recovers here. A handler whose create is not
		// idempotent then makes a duplicate external resource. One that refuses (409 "already
		// exists") reports the refusal as a create failure, which is what keycloak-provider-kog
		// measured: six creates in three minutes against a client that existed from the first
		// (oasgen-provider#676). Observe instead: it sees the resource and updates it if it
		// drifted. A recovery that found the resource absent (pending removed after the grace
		// period) still dispatches the Create, because then it is needed.
		//
		// A recovered UPDATE is converted for the same reason, and a different cost (#144). A spec
		// change made while create-pending is set is an Update event; the recovery stamps
		// external-create-succeeded, and dispatching the Update in this same pass runs it before any
		// Observe has let the handler record the resource's identifier. A handler whose Update needs
		// that identifier (rest-dynamic-controller: a path parameter taken from status) refuses
		// client-side on every retry until the next periodic resync: measured 6 failures over ~30 s,
		// then adoption only at the resync 139 s later. Observe-then-Update keeps the intent: an
		// Observe that finds the resource existing and not up to date persists the handler's
		// conditions and enqueues an Update follow-up (ObservedExisting, handleObserve), so the spec
		// change is still applied, with the handler's observation recorded first. If the Observe
		// finds no drift there is nothing to update. A recovered Delete is deliberately not
		// converted: an Observe would not delete.
		if resourceExists && (evt.EventType == ctrlevent.Create || evt.EventType == ctrlevent.Update) {
			// "Create" keeps the exact text consumers already grep for.
			lg.Debug(fmt.Sprintf("Dispatching the recovered %s as Observe: the resource exists", evt.EventType))
			evt.EventType = ctrlevent.Observe
		}
	}

	if !meta.WasDeleted(el) {
		finalizers := el.GetFinalizers()
		exist := slices.Contains(finalizers, finalizerName)

		if !exist {
			el.SetFinalizers(append(finalizers, finalizerName))
			el, err = tools.Update(ctx, el, tools.UpdateOptions{
				Pluralizer:    c.pluralizer,
				DynamicClient: c.dynamicClient,
			})
			if err != nil {
				lg.Error(err, "Cannot add finalizer")
				c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
				return err
			}
		}
	}

	// #77: a value whose continue window has closed is marked NOW: past the pause check and every
	// path that releases the object without acting, and before anything acts. A conflict ends the
	// pass before it acts; the worker requeues it quietly.
	if merr := c.writeMarkerIf(ctx, el, tracePassFrom(ctx), tracecontext.Now); merr != nil {
		return merr
	}

	// THE MANAGEMENT POLICY GATES THE DISPATCH, not only handleObserve's follow-up (#110 Phase 0).
	// A Create or Update reaches this switch from three sources: handleObserve's follow-up, the
	// informer (CRUpdated maps to Update by default, event/actionsevent.go), and the watched
	// annotations (removing external-create-pending enqueues a Create, builder/options.go). Gating
	// only handleObserve left the second and third calling the handler's Create/Update on a
	// resource whose policy forbids it. A withheld verb is dispatched as Observe instead, and
	// handleObserve applies the policy's outcome (an error for observe-only on an absent resource,
	// success otherwise), so there is one place that decides it.
	//
	// An Update is also dispatched as Observe when the policy withholds CREATE and nothing has shown
	// the resource exists (evt.ObservedExisting unset). Verb sets made "update but not create"
	// reachable (#110 D1, e.g. "observe,update"), and an informer Update went straight to the
	// handler even when the resource was absent, where an upsert creates it. handleObserve then
	// either finds it absent (create withheld: nothing written) or finds drift and queues an Update
	// marked ObservedExisting, which runs. Measured before this: under "observe,update" an Update
	// event on an absent resource called the handler's Update once (provider-runtime found the same
	// shape on its side, provider-runtime#115).
	if d := decisionFor(ctx, el); (evt.EventType == ctrlevent.Create && !d.May(managementpolicy.Create)) ||
		(evt.EventType == ctrlevent.Update && !d.May(managementpolicy.Update)) ||
		(evt.EventType == ctrlevent.Update && !d.May(managementpolicy.Create) && !evt.ObservedExisting) {
		lg.Debug("Dispatching as Observe: the management policy does not allow this verb, or withholds create and the resource has not been observed to exist",
			"verb", evt.EventType, "policy", el.GetAnnotations()[meta.AnnotationKeyManagementPolicy])
		evt.EventType = ctrlevent.Observe
	}

	// A CREATE THAT A SUCCESSFUL CREATE HAS SUPERSEDED RUNS AS AN OBSERVE (#191). A Create event is
	// a request made at evt.QueuedAt. If external-create-succeeded was stamped after that, the
	// request was answered by another event for the same object (the recovery's pending removal
	// queues one from the annotation watch while the same pass's Observe queues a follow-up; both
	// ask for the one create), and calling the handler's Create again duplicates the external
	// resource on a vendor that assigns ids. Dispatched as Observe, not dropped: the Observe sees
	// the resource, and handles drift or a resource that is absent after all (it then queues a
	// Create stamped after the success, which runs).
	if evt.EventType == ctrlevent.Create && createSuperseded(evt.QueuedAt, meta.GetExternalCreateSucceeded(el)) {
		lg.Debug("Dispatching the Create as Observe: an external create succeeded after this event was queued",
			"queuedAt", evt.QueuedAt, "createSucceeded", meta.GetExternalCreateSucceeded(el))
		evt.EventType = ctrlevent.Observe
	}

	// A DELETE EVENT FOR AN OBJECT WITHOUT A DELETIONTIMESTAMP RUNS AS AN OBSERVE. Events carry a name, so one can
	// outlive its object (the informer queues a Delete also for an object that has just gone). It decides nothing
	// about the object of that name now. A deletionTimestamp is never taken back, so the object as it is decides;
	// its own deletion queues another event, also while this pass runs (UpdateFunc).
	if evt.EventType == ctrlevent.Delete && !meta.WasDeleted(el) {
		lg.Info("Dispatching the Delete as Observe: the object is not being deleted, the event is for an earlier one of the same name")
		evt.EventType = ctrlevent.Observe
	}

	lg.Debug("Start processing")
	switch evt.EventType {
	case ctrlevent.Create:
		// WasDeleted gates the finalizer-ADD above; it never gated this dispatch. So a Create
		// queued before the object acquired a deletionTimestamp — or requeued after a restart —
		// was still dispatched, and handleCreate called externalClient.Create on an object that is
		// being deleted. Observed on a live cluster: THREE creates after the deletionTimestamp,
		// interleaved with the delete attempts, because it re-dispatches for as long as the delete
		// is in flight rather than once.
		//
		// Harmless only while the external API refuses the create. When it SUCCEEDS the sequence is
		// create succeeds -> delete completes -> finalizer released -> CR reaped -> the external
		// resource remains with nothing referencing it, and its identifier may never have been
		// persisted because the create's status write races the deletion. On billable resources
		// that is an unbounded leak, one orphan per reconcile, that no later reconcile can notice
		// because the object that would have pointed at it is gone.
		//
		// Dropped rather than requeued: the object is going away, so there is no later moment at
		// which creating it becomes correct. Deliberately narrow — Update and Observe are left
		// dispatching, because an update during deletion is wasteful rather than destructive and
		// the create-recovery path above intentionally reconciles objects in odd states.
		if meta.WasDeleted(el) {
			lg.Debug("Dropping a Create event for an object that is being deleted; creating an "+
				"external resource now would orphan it once the object is reaped",
				"deletion-timestamp", el.GetDeletionTimestamp())
			return nil
		}
		err = c.handleCreate(ctx, evt.ObjectRef)
		c.recordMetric(evt, "create", err)
		return err
	case ctrlevent.Update:
		err = c.handleUpdate(ctx, evt.ObjectRef)
		c.recordMetric(evt, "update", err)
		return err
	case ctrlevent.Delete:
		err = c.handleDelete(ctx, evt.ObjectRef, uid)
		c.recordMetric(evt, "delete", err)
		return err
	default:
		err = c.handleObserve(ctx, evt.ObjectRef, evt.PostWrite)
		c.recordMetric(evt, "observe", err)
		return err
	}
}

// acquireRateLimit decides whether this pass may call the handler, and returns a context carrying
// the governor as the signal sink when it may.
//
// WITHOUT A GOVERNOR NOTHING IS GATED. With one, the pass always asks it, with the handler's key or
// with "" when there is none:
//
//	handler does not name a key        it never opted in (no ratelimit.RateLimitKeyer)
//	the key cannot be determined       an error or an empty key from RateLimitKey
//
// A keyless pass is not gated by any key's state, but IS gated by the governor's local capacity when
// saturation is on (#66): the controller's own CPU bounds every pass, keyed or not. Without
// saturation a keyless pass is not gated at all, exactly as before.
//
// AN UNDETERMINABLE KEY FAILS OPEN to keyless, and that is the opposite of plumbing's dialguard on purpose. dialguard is a
// security control, where "could not determine" must refuse: the cost of guessing wrong is a
// credential sent somewhere it should not go. This is a throttle. Failing closed on a key it cannot
// compute would stop every reconcile of the object for as long as the keyer is wrong — a wedge —
// while failing open costs at most the 429 the server will enforce anyway. Same question, opposite
// answer, because the two failures are not the same size.
//
// The sink is installed only when the pass is gated: a governor accumulating state for keys it can
// never gate would be memory with no purpose.
func (c *Controller) acquireRateLimit(ctx context.Context, el *unstructured.Unstructured) (context.Context, func(), *ratelimit.Deferral) {
	noop := func() {}
	if c.governor == nil {
		return ctx, noop, nil
	}
	key := ""
	if keyer, ok := c.externalClient.(ratelimit.RateLimitKeyer); ok {
		k, err := keyer.RateLimitKey(el)
		if err != nil {
			contextutils.Logger(ctx).Warn("Cannot determine the rate-limit key; proceeding without one (the local capacity still applies)", "err", err)
		} else {
			key = k
		}
	}
	release, d := c.governor.TryAcquire(key)
	if d != nil {
		return ctx, noop, d
	}
	if key == "" {
		// Gated by the local capacity at most: no key's state to feed, so no sink.
		return ctx, release, nil
	}
	return ratelimit.WithSink(ctx, c.governor), release, nil
}

// deferPass records that this pass was deferred and returns a DeferredError for the worker to
// requeue.
//
// SYNCED ONLY, READY UNTOUCHED. The handler did not run, so nothing was learned about the resource;
// Ready is the handler's finding, and overwriting it would repeat #45, where ObserveFailed
// overwrote a handler's own verdict. Synced=False is correct: nothing is converging this object
// right now, which is the semantic the pause conditions already carry.
//
// NOT SILENCE. A deferral that records nothing is indistinguishable from a pass that ran and found
// everything fine, so a long backoff would leave conditions stale while reporting healthy. The
// condition carries the deadline in its message, because "deferred" with no deadline becomes a lie
// through elapsed time alone.
//
// A FAILED STATUS WRITE IS RETURNED AS A REAL ERROR, not as a DeferredError. That keeps an invariant
// the tests can assert: every DeferredError the worker sees has already written its condition. The
// deferral is simply re-evaluated on the retry.
func (c *Controller) deferPass(ctx context.Context, el *unstructured.Unstructured, d *ratelimit.Deferral) error {
	log := contextutils.Logger(ctx).WithValues("rateLimitKey", d.Key, "reason", string(d.Reason))

	c.metrics.IncRateLimitDeferral(ctx, d.Key, d.Reason)

	after := c.governor.RequeueAfter(d)
	cond := condition.ReconcileDeferred(d.Key, d.Until)

	// AN UNCHANGED DEFERRAL IS NOT WRITTEN AGAIN. At capacity a key requeues every second or two
	// with the same message, and during a long throttle every requeue carries the same deadline; a
	// status patch per pass would spend API writes saying nothing new, against the apiserver of a
	// controller that is already being asked to slow down.
	if deferralAlreadyRecorded(el, cond) {
		log.Debug("Reconciliation deferred by the rate-limit governor (already recorded)", "requeueAfter", after.String())
		return &ratelimit.DeferredError{Deferral: d, After: after}
	}

	if err := setConditions(el, cond); err != nil {
		log.Error(err, "Cannot set the deferral condition")
		c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
		return err
	}
	el, err := c.patchStatus(ctx, el, tools.UpdateOptions{
		Pluralizer:     c.pluralizer,
		DynamicClient:  c.dynamicClient,
		ConditionTypes: syncedTypes,
	})
	if err != nil {
		log.Error(err, "Cannot record the deferral on status")
		c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateExternalResource, err))
		return err
	}

	log.Debug("Reconciliation deferred by the rate-limit governor", "requeueAfter", after.String())
	c.recordEvent(el, event.Normal(reasonReconcileDeferred, actionProcessEvent, cond.Message))
	return &ratelimit.DeferredError{Deferral: d, After: after}
}

// deferralAlreadyRecorded reports whether el's Synced condition already says exactly what cond says.
// Status, Reason AND Message, because a new server deadline changes only the message and must be
// written.
func deferralAlreadyRecorded(el *unstructured.Unstructured, cond metav1.Condition) bool {
	for _, have := range unstructuredtools.GetConditions(el) {
		if have.Type == cond.Type {
			return have.Status == cond.Status && have.Reason == cond.Reason && have.Message == cond.Message
		}
	}
	return false
}

// pausedAlreadyRecorded reports whether el already carries BOTH conditions the pause short-circuit
// writes (Synced=ReconcilePaused and Ready=ReconcilePaused), by the same rule as
// deferralAlreadyRecorded: same type, status, reason and message. Either one missing or different
// (a first pause, or a pause after an unpause let the handler rewrite them) is a transition.
func pausedAlreadyRecorded(el *unstructured.Unstructured, ready metav1.Condition) bool {
	return deferralAlreadyRecorded(el, condition.ReconcilePaused()) &&
		deferralAlreadyRecorded(el, ready)
}

// handleObserve runs one Observe pass. postWrite is true for the confirmation Observe queued after a successful Create or Update (#155),
// which never dispatches a Create or Update of its own.
func (c *Controller) handleObserve(ctx context.Context, ref objectref.ObjectRef, postWrite bool) (retErr error) {
	log := contextutils.Logger(ctx).WithValues("event", "observe").WithValues("traceId", contextutils.TraceId(ctx, false))

	if c.externalClient == nil {
		log.Warn("No event handler registered.")
		return nil
	}

	el, err := c.fetch(ctx, ref, false)
	if err != nil {
		log.Error(err, "Cannot fetch managed resource")
		return err
	}

	// ONE DELETION DECISION PER PASS (#47), captured from this function's own and only read of the
	// object before anything can change underneath it.
	//
	// The error path below takes a SECOND fetch — deliberately, and it stays: it is the write
	// target for the conditions, and `el` has been handed to a handler by then, so writing onto it
	// risks a stale resourceVersion. The defect was never "two reads". It was that a DECISION and
	// a WRITE TARGET are different uses of an object: re-fetching to write is right, and
	// re-fetching and then DECIDING from the new object — when the dispatch above was chosen from
	// the old one — is the bug. A deletion timestamp landing between the two made the pass
	// internally inconsistent, with nothing to reconcile the halves.
	//
	// The invariant is provider-runtime's, which does not have this shape: it reads once
	// (pkg/reconciler/reconciler.go:775) and takes every deletion decision from that copy, so a
	// timestamp arriving mid-reconcile surfaces as a resourceVersion conflict on the status write,
	// requeues, and the next pass sees it consistently. "Read once" does not transfer here because
	// the write needs a fresh object; "every deletion decision in one pass comes from one object"
	// does.
	//
	// STILL OPEN, and narrower than this fix: processItem takes its own earlier read and dispatches
	// to this function on it, so a deletion landing between THAT read and this one leaves the same
	// kind of disagreement one level up. Closing it means passing the fact down rather than
	// re-deriving it, which changes this function's signature and seven call sites — recorded on
	// #47 rather than folded in here.
	deletedAtEntry := meta.WasDeleted(el)

	// THE JUDGED OBJECT'S ANNOTATIONS (judged-annotations contract, rule 2). `el` here is the object
	// the handler is about to judge. The success path below RE-FETCHES `el` after Observe, to have a
	// fresh write target, so by the time the status is written `el` may carry an annotation edit the
	// verdict never saw. The digest the runtime stamps on its own verdicts is therefore taken HERE, once,
	// from the judged object, and never from the re-fetched one: a concurrent edit then reads
	// stamp != live (the reader waits and the watched edit queues a re-judgement) instead of
	// stamp == live (a fast fail on the old verdict). The error branch re-fetches too and stamps
	// nothing.
	judged := judgedDigest(el)

	start := time.Now()
	// #77: Observe is NOT an act for the runtime. A handler whose Observe applies changes calls
	// StartAct before it does, which writes the marker on el and joins the upstream trace; a
	// marker conflict comes back as its error and requeues quietly below (statusConflict).
	tracePassFrom(ctx).observing(el)
	observeCtx := ctx
	if postWrite {
		observeCtx = WithPostWriteObserve(ctx)
	}
	observation, actionErr := c.externalClient.Observe(observeCtx, el)
	// The handler's RecheckAfter is honoured on every NIL return from here on, and only there.
	defer func() {
		if retErr == nil {
			c.scheduleRecheck(ref, observation.RecheckAfter)
		}
	}()
	if actionErr == nil {
		recordObserved(ctx, observation)
	}
	if c.metrics != nil {
		c.metrics.RecordObserveDuration(ctx, time.Since(start))
		if actionErr != nil && !isRequeueAfter(actionErr) {
			c.metrics.IncObserveFailure(ctx)
		}
	}
	if actionErr != nil {
		// A handler's RequeueAfter (see RequeueAfter): a transient condition the handler verified
		// itself. Not an error and not an assessment, so nothing is written to the object, no event is
		// recorded, and requeueFailed honours the requeue without a retry-budget cost.
		if after, ok := IsRequeueAfter(actionErr); ok {
			log.Info("Observe deferred by the handler; nothing recorded on the object",
				"requeueAfter", after.String(), "cause", errors.Unwrap(actionErr))
			return actionErr
		}
		// A lost status race is not an error: requeue quietly, record nothing (#359).
		if statusConflict(actionErr) {
			log.Debug("Status write lost a race to a newer write; requeueing to recompute", "error", actionErr.Error())
			return actionErr
		}
		c.recordEvent(el, event.Warning(reasonCannotObserve, actionObserveExternalResource, actionErr))
		log.Error(actionErr, "Cannot observe external resource")

		e, err := c.fetch(ctx, ref, false)
		if err != nil {
			log.Error(err, "Cannot fetch managed resource")
			return err
		}

		// BOTH conditions, and Ready is UNKNOWN rather than left alone.
		//
		// This path used to write Synced only, so Ready kept whatever it last held — including
		// True/Available. A CR then reported ready for a resource nobody had successfully
		// observed, for as long as the observation kept failing. A stale True is silently wrong,
		// which is worse than an honest "nobody knows".
		//
		// Synced=ReconcileError STAYS, and that is a contract rather than redundancy: consumers
		// read Synced's reason to decide whether the last reconcile errored — oasgen's
		// lastReconcileErrored feeds their not-exists branch, and it fires for exactly this
		// condition. Writing Ready INSTEAD of Synced would remove a guard that works today.
		//
		// The UPDATE-failure path deliberately does NOT get this. There, Observe succeeded and
		// said not-up-to-date; the resource's health is unchanged and only the new spec failed to
		// land. Ready legitimately keeps its value, and Synced=ReconcileError is the whole story.
		// An observation failure invalidates our knowledge of health; a failed update does not.
		wrapped := errors.Wrap(actionErr, errReconcileObserve)

		// WHICH Ready to write, and the two cases where ObserveFailed is the WRONG answer.
		//
		// 1. THE HANDLER ALREADY ASSESSED IT. A handler may write a Ready FINDING and then return
		//    its error — core-provider's cdc does exactly that on two paths, with the diagnostic
		//    in the message. Overwriting that with "could not observe" replaces a finding with an
		//    absence of finding, which is worse information in the one direction an operator
		//    cannot recover from. ReadyAssessed is how a handler says so; a before/after snapshot
		//    cannot tell, because the handler's write is often the SAME value as what was there.
		//
		// 2. THE OBJECT IS BEING DELETED. handleObserve has no deletion guard — the Create branch
		//    drops deleted objects explicitly, this path does not — so a composition with a
		//    deletion timestamp reaches here. "Nobody knows" is false about an object whose fate is
		//    certain, and Deleting is what every other deletion path on this object reports.
		//
		// Synced=ReconcileError is written in ALL cases: consumers read its reason to decide
		// whether the last reconcile errored, and that guard must not depend on which Ready we
		// chose.
		readyCond := condition.ObserveFailed(wrapped.Error())
		readyWritten := false
		switch {
		case IsReadyAssessed(actionErr):
			// The handler owns Ready for this call. Write only Synced.
			err = setConditions(e, condition.ReconcileError(wrapped))
		default:
			// ONE DELETION DECISION PER PASS (#47/#48), made STICKY (#46). Two fixes to the same
			// defect, combined rather than chosen between:
			//
			//   deletedAtEntry   the decision taken ONCE, from the queue entry, at the top of this
			//                    pass. This replaces meta.WasDeleted(e): `e` is a fresh RE-FETCH of a
			//                    different object than the one the pass began with, and deciding
			//                    twice from two copies is how the two decisions came to disagree.
			//   Ready=Deleting   kept from #46. A timestamp that has not yet landed can be missing
			//                    from EITHER copy, so neither read alone is safe. A previous pass that
			//                    already concluded Deleting wrote it to Ready, and that is a durable
			//                    record independent of which copy this pass happened to read.
			//                    provider-runtime tests the same pair (pkg/reconciler/ready.go:64).
			//
			// The two are consistent rather than a second decision in disguise: a deletion timestamp
			// is permanent once set, so Ready=Deleting with deletedAtEntry false can only mean the
			// ENTRY is stale — exactly the case the sticky disjunct exists for.
			//
			// Keyed on the REASON and not on a non-True Ready: a converging object also reports a
			// non-True Ready and must not be mistaken for a deleting one.
			deleting := deletedAtEntry ||
				unstructuredtools.GetCondition(e, condition.TypeReady, condition.ReasonDeleting) != nil
			if deleting {
				readyCond = condition.Deleting()
			}
			err = setConditions(e, readyCond, condition.ReconcileError(wrapped))
			readyWritten = true
		}
		if err != nil {
			log.Error(err, "Cannot set condition")
			c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
			return err
		}

		e, err = c.patchStatus(ctx, e, tools.UpdateOptions{
			Pluralizer:     c.pluralizer,
			DynamicClient:  c.dynamicClient,
			ConditionTypes: syncedAndReady(readyWritten),
			WritesReady:    readyWritten,
		})
		if err != nil {
			log.Error(err, "Cannot update status")
			c.recordEvent(e, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
			return err
		}
		return actionErr
	}

	el, err = c.fetch(ctx, ref, false)
	if err != nil {
		log.Error(err, "Cannot fetch managed resource")
		return err
	}

	// Apply whatever the handler asked to be recorded. AFTER this re-fetch, deliberately: the
	// fetch replaces `el`, so conditions set before it are silently discarded — which is the first
	// thing I got wrong implementing core-provider#258.
	//
	// A handler cannot do this itself. Observe receives a deep copy (handlers copy to keep Observe
	// a read phase), so anything written there never leaves the function. Returning them instead
	// means they ride the single status write below rather than needing one of their own.
	//
	// A failure here is logged and does NOT abort the observation: a condition that cannot be
	// recorded must not turn a successful observe into an error, which is the shape that wedges a
	// resource.
	if len(observation.Conditions) > 0 {
		if cerr := setConditions(el, observation.Conditions...); cerr != nil {
			log.Error(cerr, "Cannot set conditions returned by the external client")
			c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, cerr))
		}
	}

	// THE HANDLER'S CONDITIONS MUST SURVIVE BOTH EARLY RETURNS (core-provider#241).
	//
	// They were applied to `el` above and then thrown away on either branch below, because the only
	// status write in this function lives in the final `else`. A handler that returned a condition
	// alongside ResourceExists=false or ResourceUpToDate=false had it set on an in-memory object
	// that was never persisted — so the API we offer ("return conditions and we will record them")
	// held on exactly one of three paths.
	//
	// Written only when the handler actually returned something, so the paths that previously did
	// no status write still do none. The write is PatchStatusConditions, which carries only
	// status.conditions, so it cannot express the absence of a handler-owned sibling field (#33).
	persistHandlerConditions := func() {
		if len(observation.Conditions) == 0 {
			return
		}
		// The handler's observedGeneration rides this patch, with the conditions it describes
		// (core-provider#831); statusOptions drops it when they carry no Ready.
		updated, perr := c.patchStatus(ctx, el, c.statusOptions(observation.ObservedGeneration, observation.ObservedAnnotationsDigest, observation.Conditions))
		if perr != nil {
			// Logged, not returned: failing the observe here would turn an unrecordable condition
			// into a wedged resource, which is the shape the comment above this block warns about.
			log.Error(perr, "Cannot persist the conditions returned by the external client")
			c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, perr))
			return
		}
		el = updated
	}

	// THE MANAGEMENT POLICY GATES CREATE AND UPDATE HERE (unstructured-runtime#110, Phase 0).
	//
	// krateo.io/management-policy was documented (docs/usage.md) as restricting which phases act,
	// and only delete honoured it (ShouldDelete in processItem): a resource annotated `observe` was
	// still created and updated. Upstream krateoplatformops/unstructured-runtime#58 fixed this; the
	// fork never carried it. The outcomes mirror provider-runtime's managed reconciler, the
	// reference Diego chose (2026-11-18):
	//
	//   - absent, policy `observe`: an error. The resource is supposed to exist and be observed;
	//     Synced=False/ReconcileError and an ExternalResourceAbsentUnderPolicy warning say it does not,
	//     and the pass is retried (provider-runtime reconciler.go ShouldOnlyObserve).
	//   - absent, create not allowed (`observe-delete`): nothing is created, the pass succeeds.
	//   - drifted, update not allowed (`observe`, `observe-delete`): nothing is updated, the pass
	//     succeeds (provider-runtime: "Skipping update due to managementPolicies").
	decision := decisionFor(ctx, el)
	createWithheld := !observation.ResourceExists && !decision.May(managementpolicy.Create)
	updateWithheld := observation.ResourceExists && !observation.ResourceUpToDate && !decision.May(managementpolicy.Update)
	// A verb the API does not declare (D8). Why names NotDeclared AHEAD of ByPolicy, so when the
	// annotation also forbids the verb the report is still the one only the API's author can fix.
	createNotDeclared := createWithheld && decision.Why(managementpolicy.Create) == managementpolicy.NotDeclared
	updateNotDeclared := updateWithheld && decision.Why(managementpolicy.Update) == managementpolicy.NotDeclared
	onlyObserve := !decision.Policy.Allows(managementpolicy.Create) && !decision.Policy.Allows(managementpolicy.Update) && !decision.Policy.Allows(managementpolicy.Delete)

	// #190: ONE deletion decision, ahead of every absent-handling branch below (the create-withheld
	// refusal, the post-write return, the Create dispatch). An object being deleted is never
	// dispatched a Create (processItem drops it: creating now would orphan the resource once the
	// object is reaped), and a CreateWithheld verdict on it is pointless, so waiting for the next
	// resync's Delete left the finalizer held. Absent is exactly what handleDelete releases on, so
	// send that. This sits AFTER the #140 gate (the ExternalCreateIncomplete block in processItem,
	// which returns for every unanswered create outcome and never reaches handleObserve), and the
	// Delete event passes through that gate again before it is dispatched.
	if !observation.ResourceExists && meta.WasDeleted(el) {
		persistHandlerConditions()
		c.enqueueFollowUp(ctx, ctrlevent.Event{
			EventType: ctrlevent.Delete,
			ObjectRef: objectref.ObjectRef{
				APIVersion: el.GetAPIVersion(),
				Kind:       el.GetKind(),
				Name:       el.GetName(),
				Namespace:  el.GetNamespace(),
			},
			QueuedAt: time.Now(),
		})
		return nil
	}

	if !observation.ResourceExists && onlyObserve && !createNotDeclared {
		persistHandlerConditions()
		passErr := errors.Wrap(errors.New(errExternalResourceNotExist), errReconcileObserve)
		c.recordEvent(el, event.Warning(reasonAbsentUnderPolicy, actionObserveExternalResource, passErr))
		conds := []metav1.Condition{condition.ReconcileError(passErr)}
		// A REFUSAL PASS stamps only together with a Ready that states the refusal (rule 2b). The
		// runtime's CreateWithheldByPolicy is exactly that, and it is a verdict about the management
		// policy annotation. When the handler wrote that Ready itself, persistHandlerConditions above
		// already carried its own stamp, and nothing here is stamped.
		absentOpts := tools.UpdateOptions{
			Pluralizer:    c.pluralizer,
			DynamicClient: c.dynamicClient,
		}
		if ready, write := createWithheldReady(el, observation.Conditions); write && createWithheld {
			conds = append(conds, ready)
			absentOpts.ObservedAnnotationsDigest = judged
			absentOpts.WritesReady = true
		}
		absentOpts.ConditionTypes = typesOf(conds)
		if err := setConditions(el, conds...); err != nil {
			log.Error(err, "Cannot set condition")
			c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
			return err
		}
		// Through patchStatus: the retraction is keyed on the cause, and here create is withheld
		// (this branch is only reached when the decision does not permit it), so a CreateWithheldByPolicy
		// the handler wrote itself is not retracted either.
		if _, err := c.patchStatus(ctx, el, absentOpts); err != nil {
			log.Error(err, "Cannot update status")
			c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
			return err
		}
		return passErr
	}

	// A CONFIRMATION Observe (#155) acts on convergence only. Absent after a successful Create, or
	// drifted after a successful Update, means the vendor has not caught up with the write: queuing
	// the Create or Update again would duplicate the create or multiply the writes. Leave the object
	// to the normal flow (a watch event or the resync), exactly as before the follow-up existed, and
	// write nothing, so Ready keeps what the action wrote.
	if postWrite && (!observation.ResourceExists || !observation.ResourceUpToDate) {
		log.Info("Post-write confirmation found the external resource not yet converged; nothing is dispatched until a watch event or the resync",
			"exists", observation.ResourceExists, "upToDate", observation.ResourceUpToDate)
		return nil
	}

	if !observation.ResourceExists && !createWithheld {
		persistHandlerConditions()
		item := ctrlevent.Event{
			EventType: ctrlevent.Create,
			ObjectRef: objectref.ObjectRef{
				APIVersion: el.GetAPIVersion(),
				Kind:       el.GetKind(),
				Name:       el.GetName(),
				Namespace:  el.GetNamespace(),
			},
			QueuedAt: time.Now(),
		}
		c.enqueueFollowUp(ctx, item)
		return nil
	} else if observation.ResourceExists && !observation.ResourceUpToDate && !updateWithheld {
		persistHandlerConditions()
		item := ctrlevent.Event{
			EventType:        ctrlevent.Update,
			ObservedExisting: true, // handleObserve saw the resource exist and drift
			ObjectRef: objectref.ObjectRef{
				APIVersion: el.GetAPIVersion(),
				Kind:       el.GetKind(),
				Name:       el.GetName(),
				Namespace:  el.GetNamespace(),
			},
			QueuedAt: time.Now(),
		}
		c.enqueueFollowUp(ctx, item)
		return nil
	} else {
		// DO NOT OVERRIDE A CONDITION THE HANDLER EXPLICITLY RETURNED (core-provider#241).
		//
		// ReconcileSuccess() is Synced=True. Stamping it unconditionally overwrote whatever the
		// handler had just returned for Synced, which made one documented state unreachable: the
		// cdc's GRACEFUL pause returns ResourceExists=true and ResourceUpToDate=true, so it lands
		// here, and any Synced it set was replaced on the same reconcile. The annotation pause
		// escapes only by returning earlier (ReconcilePaused at the top of processItem) — so two
		// pause mechanisms had inconsistent condition shapes for no reason anyone chose.
		//
		// "Up to date" is the runtime's conclusion from ResourceUpToDate, and it is right by
		// default. But a handler that returns a Synced condition is making a MORE specific
		// statement about its own convergence, and the specific statement wins. The runtime's
		// default is a default, not an override.
		if !hasConditionType(observation.Conditions, condition.TypeSynced) {
			err = setConditions(el, condition.ReconcileSuccess())
			if err != nil {
				log.Error(err, "Cannot set condition")
				c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
				return err
			}
		}
		// THE STAMP (core-provider#831). A handler's own ObservedGeneration rides this patch with its
		// conditions. The runtime's own verdicts, CreateNotDeclared and UpdateNotDeclared, stamp the
		// generation they judged (metadata.generation) on Ready and on status in this same write.
		// Nothing else here is stamped: CreateWithheldByPolicy is a verdict about the annotation, not
		// a judgment of the spec.
		//
		// THE ANNOTATIONS STAMP, same write. A handler's own ObservedAnnotationsDigest rides with its
		// conditions (statusOptions). Where the RUNTIME writes the Ready (the three refusals below,
		// which are verdicts about the verbs and the management policy), the digest is the judged
		// object's, captured before Observe: `el` has been re-fetched since, and its annotations are
		// not the ones this verdict was decided with. A pass that writes no Ready (Synced only,
		// updateWithheld) stamps nothing.
		statusOpts := c.statusOptions(observation.ObservedGeneration, observation.ObservedAnnotationsDigest, observation.Conditions)
		// This write sets the handler's conditions (statusOptions), the Synced default or the
		// handler's, and the runtime's own Ready of the cases below (WritesReady).
		statusOpts.ConditionTypes = appendTypes(statusOpts.ConditionTypes, condition.TypeSynced)
		switch {
		case createNotDeclared:
			gen := el.GetGeneration()
			err = setConditions(el, stampedReady(condition.CreateNotDeclared(createNotDeclaredMessage), gen))
			statusOpts.ObservedGeneration = gen
			statusOpts.ObservedAnnotationsDigest = judged
			statusOpts.WritesReady = true
		case createWithheld:
			if ready, write := createWithheldReady(el, observation.Conditions); write {
				err = setConditions(el, ready)
				statusOpts.ObservedAnnotationsDigest = judged
				statusOpts.WritesReady = true
			}
		case updateNotDeclared:
			gen := el.GetGeneration()
			err = setConditions(el, stampedReady(condition.UpdateNotDeclared(updateNotDeclaredMessage), gen))
			statusOpts.ObservedGeneration = gen
			statusOpts.ObservedAnnotationsDigest = judged
			statusOpts.WritesReady = true
		}
		if err != nil {
			log.Error(err, "Cannot set condition")
			c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
			return err
		}
		if statusOpts.WritesReady {
			statusOpts.ConditionTypes = appendTypes(statusOpts.ConditionTypes, condition.TypeReady)
		}
		el, err = c.patchStatus(ctx, el, statusOpts)
		if err != nil {
			log.Error(err, "Cannot update status")
			c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
			return err
		}
		switch {
		case createNotDeclared:
			log.Info("External resource does not exist, and the external API declares no create verb; nothing created")
		case updateNotDeclared:
			log.Info("External resource is not up to date, and the external API declares no update verb; nothing updated")
		case createWithheld:
			log.Info("External resource does not exist, and the management policy does not allow create; nothing created", "policy", el.GetAnnotations()[meta.AnnotationKeyManagementPolicy])
		case updateWithheld:
			log.Info("External resource is not up to date, and the management policy does not allow update; nothing updated", "policy", el.GetAnnotations()[meta.AnnotationKeyManagementPolicy])
		default:
			log.Info("External resource is up to date")
		}
	}

	return nil
}

func (c *Controller) handleCreate(ctx context.Context, ref objectref.ObjectRef) (retErr error) {
	log := contextutils.Logger(ctx).WithValues("event", "create").WithValues("traceId", contextutils.TraceId(ctx, false))

	if c.externalClient == nil {
		log.Warn("No event handler registered.")
		return nil
	}
	el, err := c.fetch(ctx, ref, false)
	if err != nil {
		log.Error(err, "Cannot fetch managed resource")
		return err
	}

	// We write this annotation for two reasons. Firstly, it helps
	// us to detect the case in which we fail to persist critical
	// information (like the external name) that may be set by the
	// subsequent external.Create call. Secondly, it guarantees that
	// we're operating on the latest version of our resource. We
	// don't use the CriticalAnnotationUpdater because we _want_ the
	// update to fail if we get a 409 due to a stale version.
	meta.SetExternalCreatePending(el, time.Now())
	c.noteOwnMarker(el, meta.AnnotationKeyExternalCreatePending)
	if el, uerr := tools.Update(ctx, el, tools.UpdateOptions{
		Pluralizer:    c.pluralizer,
		DynamicClient: c.dynamicClient,
	}); uerr != nil {
		log.Error(uerr, errUpdateManaged)
		c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionCreateEvent, errors.Wrap(uerr, errUpdateManaged)))
		// If we cannot update the managed resource, we set the conditions
		el, err := c.fetch(ctx, ref, false)
		if err != nil {
			log.Error(err, "Cannot fetch managed resource")
			return err
		}
		// ONE error value for BOTH conditions, so Ready's message and Synced's cannot diverge.
		wrapped := errors.Wrap(uerr, errUpdateManaged)
		err = setConditions(el,
			condition.WithMessage(condition.Creating(), wrapped.Error()),
			condition.ReconcileError(wrapped))
		if err != nil {
			log.Error(err, "Cannot set conditions")
			c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
			return err
		}
		el, err = c.patchStatus(ctx, el, tools.UpdateOptions{
			Pluralizer:     c.pluralizer,
			DynamicClient:  c.dynamicClient,
			ConditionTypes: readySyncedTypes,
			WritesReady:    true,
		})
		if err != nil {
			log.Error(err, "Cannot update status")
			c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
			return err
		}
		return errors.Wrap(uerr, errUpdateManaged)
	}

	el, err = c.fetch(ctx, ref, false)
	if err != nil {
		log.Error(err, "Cannot fetch managed resource")
		return err
	}

	start := time.Now()
	// #77: the marker due before the first act, then the joined act step (only for a new
	// traceparent value, once). A marker conflict ends the pass before it acts.
	actCtx, act, merr := c.beginAct(ctx, el, "create")
	if merr != nil {
		return merr
	}
	// A ResultCreator says whether it requested anything; a plain client's nil Create means it did.
	// The call stays HERE, in the handler entry point: only the entry points sit behind
	// processItem's rate-limit gate (TestRateLimitGateIsTheOnlyWayToTheExternalClient).
	var created CreateResult
	var actionErr error
	// wrote is set only where the pass ends having requested a create and recorded it (#155): the
	// not-requested return is not a write and gets only the handler's own hint.
	wrote := false
	defer func() {
		if retErr != nil {
			return
		}
		if created.RecheckAfter > 0 {
			c.scheduleRecheck(ref, created.RecheckAfter) // the handler's own hint is its own Observe
		} else if wrote {
			c.schedulePostWriteObserve(ref, c.postWriteObserveAfter)
		}
	}()
	if rc, ok := c.externalClient.(ResultCreator); ok {
		created, actionErr = rc.CreateWithResult(actCtx, el)
	} else {
		created, actionErr = CreateResult{Requested: true}, c.externalClient.Create(actCtx, el)
	}
	actionErr = plainErrorOutsideObserve(actionErr)
	telemetry.RecordSpanError(act, actionErr)
	act.End()
	if c.metrics != nil {
		c.metrics.RecordCreateDuration(ctx, time.Since(start))
		if actionErr != nil {
			c.metrics.IncCreateFailure(ctx)
		}
	}
	if actionErr != nil {
		// A lost status race is not an error: requeue quietly, record nothing (#359).
		if statusConflict(actionErr) {
			log.Debug("Status write lost a race to a newer write; requeueing to recompute", "error", actionErr.Error())
			return actionErr
		}
		c.recordEvent(el, event.Warning(reasonCannotCreate, actionCreateExternalResource, actionErr))
		log.Error(actionErr, "Cannot create external resource")
		el, err := c.fetch(ctx, ref, false)
		if err != nil {
			log.Error(err, "Cannot fetch managed resource")
			return err
		}

		// ONLY a create known NOT to have been committed is recorded as failed: the handler
		// classified the error (ErrCreateNotCommitted), or a ResultCreator reported it requested
		// nothing (Requested=false). Any other error may have reached the vendor: leaving
		// external-create-pending the newest marker makes the next pass confirm the negative
		// (processItem's incomplete-create recovery) before it ever creates again.
		if createCommittedNot(actionErr) || !created.Requested {
			meta.SetExternalCreateFailed(el, time.Now())
			c.noteOwnMarker(el, meta.AnnotationKeyExternalCreateFailed)
			el, err = tools.Update(ctx, el, tools.UpdateOptions{
				Pluralizer:    c.pluralizer,
				DynamicClient: c.dynamicClient,
			})
			if err != nil {
				log.Error(err, "Cannot update managed resource")
				c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
				return err
			}
		} else {
			log.Info("Create outcome unknown: its existence is confirmed before any retry", "error", actionErr.Error())
		}

		// ONE error value for BOTH conditions. This is the site that produced the measured
		// Ready=False/Creating with an EMPTY message beside a complete Synced message, on a
		// create that retried forever.
		wrapped := errors.Wrap(actionErr, errReconcileCreate)
		err = setConditions(el,
			condition.WithMessage(condition.Creating(), wrapped.Error()),
			condition.ReconcileError(wrapped))
		if err != nil {
			log.Error(err, "Cannot set conditions")
			c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
			return err
		}
		// A FAILED create's own conditions (CreateResult.Conditions), upserted by Type onto the
		// RE-FETCHED object that is written, AFTER the runtime's Creating/ReconcileError: so a
		// handler's Ready (e.g. a create the vendor has refused for an hour) replaces Creating. These
		// used to be dropped on this path, since both setCreateConditions sites are past the return
		// below. A handler's Synced is NOT applied here: the pass failed, so Synced stays the
		// runtime's ReconcileError, and a handler-chosen Synced would also slip past the #117
		// precedence funnel (which rewrites only ReconcileSuccess/ReconcileError), hiding
		// DeletionPolicyInvalid, which can coexist with a create.
		if err := setFailedCreateConditions(el, created.Conditions); err != nil {
			log.Error(err, "Cannot set conditions")
			c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
			return err
		}
		// The handler's observedGeneration rides this patch only with a Ready of its own (the failed
		// create's Creating is not stamped): statusOptions checks created.Conditions.
		// No annotations stamp on a failed create: an error pass never stamps (rule 2b), whatever Ready
		// the handler returned with it.
		failedOpts := c.statusOptions(created.ObservedGeneration, "", created.Conditions)
		failedOpts.WritesReady = true // the runtime's Creating (or the handler's Ready) is written on this path
		failedOpts.ConditionTypes = appendTypes(failedOpts.ConditionTypes, condition.TypeReady, condition.TypeSynced)
		el, err = c.patchStatus(ctx, el, failedOpts)
		if err != nil {
			log.Error(err, "Cannot update managed resource")
			c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
			return err
		}

		return actionErr
	}

	if !created.Requested {
		return c.createNotRequested(ctx, ref, created)
	}

	el, err = c.fetch(ctx, ref, false)
	if err != nil {
		log.Error(err, "Cannot fetch managed resource")
		return err
	}

	meta.SetExternalCreateSucceeded(el, time.Now())
	c.noteOwnMarker(el, meta.AnnotationKeyExternalCreateSucceeded)
	if el, uerr := tools.Update(ctx, el, tools.UpdateOptions{
		Pluralizer:    c.pluralizer,
		DynamicClient: c.dynamicClient,
	}); uerr != nil {
		log.Error(uerr, errUpdateManagedAnnotations)
		c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, errors.Wrap(uerr, errUpdateManagedAnnotations)))
		// If we cannot update the managed resource, we set the conditions
		el, err := c.fetch(ctx, ref, false)
		if err != nil {
			log.Error(err, "Cannot fetch managed resource")
			return err
		}
		wrapped := errors.Wrap(uerr, errUpdateManagedAnnotations)
		err = setConditions(el,
			condition.WithMessage(condition.Creating(), wrapped.Error()),
			condition.ReconcileError(wrapped))
		if err != nil {
			log.Error(err, "Cannot set conditions")
			c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
			return err
		}
		el, err = c.patchStatus(ctx, el, tools.UpdateOptions{
			Pluralizer:     c.pluralizer,
			DynamicClient:  c.dynamicClient,
			ConditionTypes: readySyncedTypes,
			WritesReady:    true,
		})
		if err != nil {
			log.Error(err, "Cannot update status")
			c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
			return err
		}
		return errors.Wrap(uerr, errUpdateManagedAnnotations)
	}

	log.Info("Successfully requested creation of external resource")

	el, err = c.fetch(ctx, ref, false)
	if err != nil {
		log.Error(err, "Cannot fetch managed resource")
		return err
	}
	if err := setCreateConditions(el, created.Conditions); err != nil {
		log.Error(err, "Cannot set conditions")
		c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
		return err
	}
	el, err = c.patchStatus(ctx, el, withSynced(c.statusOptions(created.ObservedGeneration, created.ObservedAnnotationsDigest, created.Conditions)))
	if err != nil {
		log.Error(err, "Cannot update status")
		c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
		return err
	}
	c.recordEvent(el, event.Normal(reasonCreated, actionCreateEvent, "Successfully requested creation of external resource"))
	wrote = true
	return nil
}

// createNotRequested ends a create pass whose client reported that it requested nothing
// (ResultCreator). No create is in flight, so external-create-pending is cleared. Nothing is recorded
// as created: no external-create-succeeded and no CreatedExternalResource event. Synced records the
// pass as successful, and Ready is left as the client persisted it.
func (c *Controller) createNotRequested(ctx context.Context, ref objectref.ObjectRef, created CreateResult) error {
	log := contextutils.Logger(ctx).WithValues("event", "create").WithValues("traceId", contextutils.TraceId(ctx, false))

	el, err := c.fetch(ctx, ref, false)
	if err != nil {
		log.Error(err, "Cannot fetch managed resource")
		return err
	}
	// The pending marker is CLOSED, not deleted: deleting external-create-pending fires the builder's
	// OnDelete watch, which enqueues a Create immediately, so every not-requested pass scheduled the
	// next one with no rate limit (~5 metadata writes a second per object, oasgen-provider#674). A
	// not-requested timestamp ends ExternalCreateIncomplete as succeeded and failed do, changes no
	// watched annotation, and the next pass waits for the normal resync.
	meta.SetExternalCreateNotRequested(el, time.Now())
	if el, uerr := tools.Update(ctx, el, tools.UpdateOptions{
		Pluralizer:    c.pluralizer,
		DynamicClient: c.dynamicClient,
	}); uerr != nil {
		log.Error(uerr, errUpdateManagedAnnotations)
		c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, errors.Wrap(uerr, errUpdateManagedAnnotations)))
		return errors.Wrap(uerr, errUpdateManagedAnnotations)
	}

	log.Info("External create not requested by the client; nothing recorded as created", "reason", created.Reason)

	el, err = c.fetch(ctx, ref, false)
	if err != nil {
		log.Error(err, "Cannot fetch managed resource")
		return err
	}
	if err := setCreateConditions(el, created.Conditions); err != nil {
		log.Error(err, "Cannot set conditions")
		c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
		return err
	}
	if el, err = c.patchStatus(ctx, el, withSynced(c.statusOptions(created.ObservedGeneration, created.ObservedAnnotationsDigest, created.Conditions))); err != nil {
		log.Error(err, "Cannot update status")
		c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
		return err
	}
	return nil
}

func (c *Controller) handleUpdate(ctx context.Context, ref objectref.ObjectRef) error {
	log := contextutils.Logger(ctx).WithValues("event", "update").WithValues("traceId", contextutils.TraceId(ctx, false))
	if c.externalClient == nil {
		log.Warn("No event handler registered.")
		return nil
	}

	el, err := c.fetch(ctx, ref, false)
	if err != nil {
		log.Error(err, "Cannot fetch managed resource")
		return err
	}

	start := time.Now()
	// #77: the marker due before the first act, then the joined act step (only for a new
	// traceparent value, once). A marker conflict ends the pass before it acts.
	actCtx, act, merr := c.beginAct(ctx, el, "update")
	if merr != nil {
		return merr
	}
	actionErr := plainErrorOutsideObserve(c.externalClient.Update(actCtx, el))
	telemetry.RecordSpanError(act, actionErr)
	act.End()
	if c.metrics != nil {
		c.metrics.RecordUpdateDuration(ctx, time.Since(start))
		if actionErr != nil {
			c.metrics.IncUpdateFailure(ctx)
		}
	}
	if actionErr != nil {
		// A lost status race is not an error: requeue quietly, record nothing (#359).
		if statusConflict(actionErr) {
			log.Debug("Status write lost a race to a newer write; requeueing to recompute", "error", actionErr.Error())
			return actionErr
		}
		c.recordEvent(el, event.Warning(reasonCannotUpdate, actionUpdateEvent, actionErr))
		log.Error(actionErr, "Cannot update external resource")
		e, err := c.fetch(ctx, ref, false)
		if err != nil {
			log.Error(err, "Cannot fetch managed resource")
			return err
		}

		err = setConditions(e, condition.ReconcileError(errors.Wrap(actionErr, errReconcileUpdate)))
		if err != nil {
			log.Error(err, "Cannot set condition")
			c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
			return err
		}

		el, err = c.patchStatus(ctx, e, tools.UpdateOptions{
			Pluralizer:     c.pluralizer,
			DynamicClient:  c.dynamicClient,
			ConditionTypes: syncedTypes,
		})
		if err != nil {
			log.Error(err, "Cannot update status")
			c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
			return err
		}

		return actionErr
	}

	el, err = c.fetch(ctx, ref, false)
	if err != nil {
		log.Error(err, "Cannot fetch managed resource")
		return err
	}

	err = setConditions(el, condition.ReconcileSuccess())
	if err != nil {
		log.Error(err, "Cannot set conditions")
		c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
		return err
	}
	el, err = c.patchStatus(ctx, el, tools.UpdateOptions{
		Pluralizer:     c.pluralizer,
		DynamicClient:  c.dynamicClient,
		ConditionTypes: syncedTypes,
	})
	if err != nil {
		log.Error(err, "Cannot update status")
		c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
		return err
	}
	log.Info("Successfully requested update of external resource")
	c.recordEvent(el, event.Normal(reasonUpdated, actionUpdateEvent, "Successfully requested update of external resource"))
	// One Observe after the settle delay, so Ready stops saying Updating once the vendor has converged
	// instead of at the next resync (#155).
	c.schedulePostWriteObserve(ref, c.postWriteObserveAfter)
	return nil
}

// startOver ends a pass whose object is not the one it decided about: the same event runs again at once and
// decides from the object as it is then. Not a failure, so it costs no retry.
func startOver() error { return &requeueAfter{priority: HighPriority} }

// handleDelete deletes the external resource of the object with the given UID, the one processItem decided
// about, and releases it. It acts on no other object that has taken the name.
func (c *Controller) handleDelete(ctx context.Context, ref objectref.ObjectRef, uid types.UID) error {
	log := contextutils.Logger(ctx).WithValues("event", "delete").WithValues("traceId", contextutils.TraceId(ctx, false))
	if c.externalClient == nil {
		log.Warn("No event handler registered.")
		return nil
	}

	el, err := c.fetch(ctx, ref, false)
	if err != nil {
		log.Error(err, "Cannot fetch managed resource")
		return err
	}
	// The policy is read again because the create recovery can lie between processItem's answer and here.
	if el.GetUID() != uid || !meta.WasDeleted(el) || !decisionFor(ctx, el).May(managementpolicy.Delete) {
		log.Info("Not deleting: the object is not the one this pass decided about; starting over")
		return startOver()
	}
	start := time.Now()
	// #77: the marker due before the first act, then the joined act step (only for a new
	// traceparent value, once). A marker conflict ends the pass before it acts.
	actCtx, act, merr := c.beginAct(ctx, el, "delete")
	if merr != nil {
		return merr
	}
	actionErr := plainErrorOutsideObserve(c.externalClient.Delete(actCtx, el))
	telemetry.RecordSpanError(act, actionErr)
	act.End()
	if c.metrics != nil {
		c.metrics.RecordDeleteDuration(ctx, time.Since(start))
		if actionErr != nil {
			c.metrics.IncDeleteFailure(ctx)
		}
	}
	if actionErr != nil {
		// A lost status race is not an error: requeue quietly, record nothing (#359).
		if statusConflict(actionErr) {
			log.Debug("Status write lost a race to a newer write; requeueing to recompute", "error", actionErr.Error())
			return actionErr
		}
		log.Error(actionErr, "Cannot delete external resource")
		c.recordEvent(el, event.Warning(reasonCannotDelete, actionDeleteExternalResource, actionErr))

		wrapped := errors.Wrap(actionErr, errReconcileDelete)
		err := setConditions(el,
			condition.WithMessage(condition.Deleting(), wrapped.Error()),
			condition.ReconcileError(wrapped))
		if err != nil {
			log.Error(err, "Cannot set condition")
			c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
			return err
		}
		el, err = c.patchStatus(ctx, el, tools.UpdateOptions{
			Pluralizer:     c.pluralizer,
			DynamicClient:  c.dynamicClient,
			ConditionTypes: readySyncedTypes,
			WritesReady:    true,
		})
		if err != nil {
			log.Error(err, "Cannot update status")
			c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
			return err
		}
		return actionErr
	}

	el, err = c.fetch(ctx, ref, false)
	if err != nil {
		log.Error(err, "Cannot fetch managed resource")
		return err
	}
	if el.GetUID() != uid {
		log.Info("The deleted object is gone and another one has its name; nothing is written to it, starting over")
		return startOver()
	}

	err = setConditions(el, condition.Deleting(), condition.ReconcileSuccess())
	if err != nil {
		log.Error(err, "Cannot set conditions")
		c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, err))
		return err
	}
	el, err = c.patchStatus(ctx, el, tools.UpdateOptions{
		Pluralizer:     c.pluralizer,
		DynamicClient:  c.dynamicClient,
		ConditionTypes: readySyncedTypes,
		WritesReady:    true,
	})
	if err != nil {
		log.Error(err, "Cannot update managed resource")
		c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
		return err
	}

	// #122: remove OUR finalizer only. This used to clear every finalizer ([]string{}), so another
	// owner's finalizer (or Kubernetes' foregroundDeletion) was stripped and the object deleted
	// while that owner still held it. The orphan path and the unanswerable-delete path already did this.
	meta.RemoveFinalizer(el, finalizerName)
	el, err = tools.Update(ctx, el, tools.UpdateOptions{
		Pluralizer:    c.pluralizer,
		DynamicClient: c.dynamicClient,
	})
	if err != nil {
		log.Error(err, "Cannot remove finalizer")
		c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
		return err
	}
	tracePassFrom(ctx).forget() // the finalizer is gone, and the memo entry with it (#77)

	// "External resource is gone", NOT "deletion requested" — because a nil from Delete establishes
	// only the first (#34).
	//
	// externalClient.Delete is called unconditionally above: there is no Observe-reported-present
	// precondition, so nil means EITHER the client deleted it OR it was already absent, and at this
	// point the runtime cannot tell which. Claiming a request was made is an assertion about our own
	// action that the return value does not support.
	//
	// Measured by the aruba-provider-kog session on a run where ZERO DELETE requests reached the
	// vendor API for the whole lifetime of the CR (148 GETs, 1 POST, 0 DELETEs). An operator removed
	// the resource by hand; the next verification found it absent, returned nil, and the runtime
	// logged that it had requested the deletion. Everything it DID was correct — only the sentence
	// was wrong, and an operator reading it concludes the controller removed the resource.
	//
	// DO NOT "fix" the identical sentence in provider-runtime's reconciler to match. It is correct
	// there, and for a reason that is not the wording: that path fires only after Observe reported
	// the resource PRESENT, then requeues to verify while holding the finalizer. Already-gone never
	// reaches it, because Observe reports absent and Delete is never called. The precondition is
	// what makes the claim true, and this path has none.
	log.Info("External resource is gone; releasing finalizer")
	c.recordEvent(el, event.Normal(reasonDeleted, actionDeleteEvent, "External resource is gone; releasing finalizer"))
	return nil
}

// errLeftSelector is fetch's answer for an object that exists but no longer matches this
// controller's label selector (core-provider#533). The informer stops delivering such an object,
// but an event queued before it left, or a re-read in the middle of a pass, still reaches it through
// the live Get. Acting on it is acting on an object another controller now owns: on a composition
// version bump, the retiring controller rendered its OLD chart with the composition's NEW values,
// which a write at the new apiVersion had already re-labelled away from it. Not a failure: the
// event is dropped, never requeued (requeueFailed).
var errLeftSelector = errors.New("the object no longer matches this controller's label selector")

func (c *Controller) fetch(ctx context.Context, ref objectref.ObjectRef, clean bool) (res *unstructured.Unstructured, err error) {
	if c.dynamicClient == nil {
		return nil, fmt.Errorf("dynamic client is not configured")
	}
	start := time.Now()
	defer func() {
		if c.metrics == nil {
			return
		}
		c.metrics.RecordGetDuration(ctx, time.Since(start))
		if err != nil {
			c.metrics.IncGetFailure(ctx)
		}
	}()
	res, err = c.dynamicClient.Resource(c.gvr).
		Namespace(ref.Namespace).
		Get(ctx, ref.Name, metav1.GetOptions{})
	if err == nil && c.selector != nil && !c.selector.Matches(labels.Set(res.GetLabels())) {
		return nil, fmt.Errorf("%w (%s): labels %v", errLeftSelector, c.selector.String(), res.GetLabels())
	}
	if err == nil {
		if clean && res != nil {
			unstructured.RemoveNestedField(res.Object,
				"metadata", "annotations", "kubectl.kubernetes.io/last-applied-configuration")
			unstructured.RemoveNestedField(res.Object, "metadata", "creationTimestamp")
			unstructured.RemoveNestedField(res.Object, "metadata", "generation")
			unstructured.RemoveNestedField(res.Object, "metadata", "uid")
		}
	}
	return res, err
}

// maxEventMessageBytes is the longest Event message the apiserver accepts through events.k8s.io/v1,
// which is the API plumbing's event recorder writes to (k8s.io/client-go/tools/events). It mirrors
// NoteLengthLimit = 1024 in k8s.io/kubernetes pkg/apis/core/validation/events.go, enforced at
// `if len(event.Message) > NoteLengthLimit` in legacyValidateEvent (v1.36.2, :184-185). Go's len is
// BYTES, so this is a byte budget, not a character one, although the apiserver's error text says
// "characters". A longer message is refused with a 400 and the recorder does not retry: the event is
// lost (#136).
const maxEventMessageBytes = 1024

// eventTruncationMarkerFormat ends a clamped message and says how many bytes of it were cut.
const eventTruncationMarkerFormat = " … [truncated %d bytes]"

// clampEventMessage returns msg unchanged when it fits maxEventMessageBytes. Otherwise it keeps the
// head of msg, cut on a UTF-8 rune boundary, and appends a marker saying how many bytes were cut; the
// result, marker included, is at most maxEventMessageBytes. The head is what is kept because it holds
// the runtime's own prefix and the start of the cause.
func clampEventMessage(msg string) (string, bool) {
	if len(msg) <= maxEventMessageBytes {
		return msg, false
	}
	keep := maxEventMessageBytes
	for {
		for keep > 0 && !utf8.RuneStart(msg[keep]) {
			keep--
		}
		marker := fmt.Sprintf(eventTruncationMarkerFormat, len(msg)-keep)
		if keep+len(marker) <= maxEventMessageBytes {
			return msg[:keep] + marker, true
		}
		// The marker's own length depends on the digits of the count, so make room for it and go
		// round again: keep strictly shrinks, so this ends.
		keep = maxEventMessageBytes - len(marker)
	}
}

// eventObjectRef names obj for a log line: kind and namespace/name where it has them.
func eventObjectRef(obj runtime.Object) string {
	kind := obj.GetObjectKind().GroupVersionKind().Kind
	if kind == "" {
		kind = fmt.Sprintf("%T", obj)
	}
	if n, ok := obj.(interface {
		GetNamespace() string
		GetName() string
	}); ok {
		return fmt.Sprintf("%s %s/%s", kind, n.GetNamespace(), n.GetName())
	}
	return kind
}

// Safe record event - do not panic if obj is nil.
//
// The message is clamped to what the apiserver accepts BEFORE either recorder sees it, so every call
// site is covered by construction (#136): an over-long message was refused with a 400 and lost, with
// no retry. The full text is logged once at Warn when that happens, so nothing is lost.
func (c *Controller) recordEvent(obj runtime.Object, e event.Event) {
	if obj == nil {
		c.logger.Debug("Cannot record event, object is nil")
		return
	}

	if clamped, cut := clampEventMessage(e.Message); cut {
		c.logger.Warn("Event message exceeds the apiserver's limit and was truncated; the full text is in this log line",
			"object", eventObjectRef(obj), "reason", string(e.Reason), "type", string(e.Type),
			"limitBytes", maxEventMessageBytes, "originalBytes", len(e.Message), "message", e.Message)
		e.Message = clamped
	}

	// A Normal event is published every time; everything else goes through the throttled recorder,
	// which suppresses a repeat with an unchanged message (#141). The route is chosen by the event's
	// TYPE: this once compared the REASON with "Normal", which no real reason equals, so every event
	// was throttled.
	if e.Type == event.TypeNormal {
		c.recorder.Event(obj, e)
		return
	}

	c.throttledRecorder.Event(obj, e)
}

// setCreateConditions records a nil-error create's conditions on el: the client's own (CreateResult.
// Conditions, upserted by Type), then the runtime's default Synced=ReconcileSuccess only when the
// client gave no Synced. The same rule as Observe's (core-provider#241): the client's statement about
// its own convergence is more specific than the runtime's default.
// setFailedCreateConditions applies a failed create's own conditions, every type but Synced (see the
// call site).
func setFailedCreateConditions(el *unstructured.Unstructured, conds []metav1.Condition) error {
	var keep []metav1.Condition
	for _, c := range conds {
		if c.Type != condition.TypeSynced {
			keep = append(keep, c)
		}
	}
	if len(keep) == 0 {
		return nil
	}
	return setConditions(el, keep...)
}

func setCreateConditions(el *unstructured.Unstructured, conds []metav1.Condition) error {
	if len(conds) > 0 {
		if err := setConditions(el, conds...); err != nil {
			return err
		}
	}
	if hasConditionType(conds, condition.TypeSynced) {
		return nil
	}
	return setConditions(el, condition.ReconcileSuccess())
}

// hasConditionType reports whether conds contains a condition of type t.
//
// Used to decide whether the runtime's default Synced stamp would OVERRIDE a statement the handler
// already made (core-provider#241). Keyed on the TYPE, not on reason or status: the question is
// "has the handler spoken about this condition", and any answer it gave is more specific than the
// runtime's default.
func hasConditionType(conds []metav1.Condition, t string) bool {
	for _, c := range conds {
		if c.Type == t {
			return true
		}
	}
	return false
}

// enqueueFollowUp queues the Create or Update an Observe pass decided on, unless the same event for the
// same object is already pending (#101).
//
// THE DEDUP EVERY INFORMER PATH APPLIES, which this path used to skip. The queue key is the whole
// Event, QueuedAt included, and the retry budget (NumRequeues) is per key. So an Observe that found
// the resource absent while a Create for it was still in backoff added a SECOND Create key, with a
// fresh budget: measured on rest-dynamic-controller as 12 vendor requests for one object where
// 1+MaxRetries = 6 were configured, two keys of 6 (oasgen-provider#769). The digest is eventType +
// objectRef, and requeue stores it for a failed pass's retry, so a Create waiting out its backoff
// holds it. A Create already pending makes another one redundant: it runs at its own backoff, which
// is what a failing create should do.
//
// After a change the follow-up is part of that change: a Create that waits out its backoff failed with
// the old spec, so it is handled like the change itself (queueChange).
func (c *Controller) enqueueFollowUp(ctx context.Context, item ctrlevent.Event) {
	if changeFrom(ctx) {
		c.queueChange(c.queue, item)
		return
	}
	c.queueOnce(c.queue, item, HighPriority)
}

type changeKey struct{}

// withChange says in ctx whether the pass acts on a change of the object.
func withChange(ctx context.Context, changed bool) context.Context {
	return context.WithValue(ctx, changeKey{}, changed)
}

func changeFrom(ctx context.Context) bool {
	changed, _ := ctx.Value(changeKey{}).(bool)
	return changed
}

// requeueAfter is what a pass returns to be run again after a delay, as a RESULT rather than an
// enqueue from inside the pass (#104). finishPass requeues it under the pass's digest, so the waiting
// key dedups the looks that arrive meanwhile.
type requeueAfter struct {
	after    time.Duration
	priority int
	// cause is what a handler said it is waiting out (RequeueAfter); nil for the runtime's own
	// requeues. Unwrap exposes it so errors.Is and errors.As see through the requeue.
	cause error
}

func (r *requeueAfter) Error() string {
	if r.cause != nil {
		return fmt.Sprintf("requeue after %s: %v", r.after, r.cause)
	}
	return fmt.Sprintf("requeue after %s", r.after)
}

func (r *requeueAfter) Unwrap() error { return r.cause }

// releaseUnanswerableOnDelete removes this controller's finalizer from an object being deleted whose
// existence check is permanently unanswerable (#119), without calling the handler's Delete, and records
// that the external resource was kept. See the gate in processItem for why.
func (c *Controller) releaseUnanswerableOnDelete(ctx context.Context, el *unstructured.Unstructured, cause error, lg logging.Logger) error {
	msg := fmt.Errorf("%s %s/%s is being deleted and its external resource's existence can never be checked, so its finalizer is released without a delete and the external resource, if one was created, is kept: %w",
		el.GetKind(), el.GetNamespace(), el.GetName(), cause)
	if slices.Contains(el.GetFinalizers(), finalizerName) {
		meta.RemoveFinalizer(el, finalizerName)
		updated, err := tools.Update(ctx, el, tools.UpdateOptions{
			Pluralizer:    c.pluralizer,
			DynamicClient: c.dynamicClient,
		})
		if err != nil {
			lg.Error(err, "Cannot remove finalizer")
			c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, err))
			return err
		}
		el = updated
		tracePassFrom(ctx).forget() // the finalizer is gone, and the memo entry with it (#77)
	}
	lg.Warn("Existence can never be checked for an object being deleted; finalizer released, external resource kept", "error", cause.Error())
	c.recordEvent(el, event.Warning(reasonKeptExistenceUnanswerable, actionDeleteExternalResource, msg))
	return nil
}

// defaultPostWriteObserveAfter is the DEFAULT of Options.PostWriteObserveAfter (#155): how long after a
// successful Create or Update the follow-up Observe runs. Not measured against any vendor.
const defaultPostWriteObserveAfter = 5 * time.Second

// maxPostWriteObserveAfter is the longest Options.PostWriteObserveAfter New accepts. The delay is
// clamped to the resync period anyway; the cap only rejects a unit mistake.
const maxPostWriteObserveAfter = time.Hour

// MinRecheckAfter is the floor of a handler's RecheckAfter. A hint below it is raised to it, so a
// handler that returns a tiny or constant hint cannot turn the queue into a hot loop.
const MinRecheckAfter = time.Second

// clampRecheck maps a handler's RecheckAfter to the delay actually used. ok is false for zero (and
// negative): no hint, today's behaviour. Otherwise the result lies in [MinRecheckAfter, resync]; a
// hint longer than the resync period is what resync already does, so it is clamped down to it. If the
// resync period is itself below the floor the ceiling wins.
func clampRecheck(hint, resync time.Duration) (d time.Duration, ok bool) {
	if hint <= 0 {
		return 0, false
	}
	if hint < MinRecheckAfter {
		hint = MinRecheckAfter
	}
	if resync > 0 && hint > resync {
		hint = resync
	}
	return hint, true
}

func ref2key(r objectref.ObjectRef) string {
	return r.APIVersion + "|" + r.Kind + "|" + r.Namespace + "|" + r.Name
}

// scheduleRecheck queues an Observe for ref after the clamped hint. It is called only on a nil-error
// return (handleObserve, handleCreate), makes no external call, and is not an entry point: the queued
// Observe goes through processItem, hence the rate-limit gate, like any other.
//
// AddAfter semantics (AddOpts.After, RateLimited false), NOT AddRateLimited, for the reason requeueFailed
// gives for a deferral: a rate-limited add counts toward NumRequeues and grows the item's backoff,
// and a hint that will settle on its own is not a failure. No queue mark is set, so a watch event
// arriving before it fires is queued at once and runs first, as today. recheckPending keeps one
// recheck per object: a pending one that fires no later than this one makes this one redundant.
func (c *Controller) scheduleRecheck(ref objectref.ObjectRef, hint time.Duration) {
	c.scheduleObserve(ref, hint, false)
}

// schedulePostWriteObserve queues the confirmation Observe after a successful write (#155), through
// the same scheduler and dedup as scheduleRecheck.
func (c *Controller) schedulePostWriteObserve(ref objectref.ObjectRef, delay time.Duration) {
	c.scheduleObserve(ref, delay, true)
}

func (c *Controller) scheduleObserve(ref objectref.ObjectRef, hint time.Duration, postWrite bool) {
	d, ok := clampRecheck(hint, c.resyncPeriod)
	if !ok {
		return
	}
	now := time.Now()
	deadline := now.Add(d)
	key := ref2key(ref)
	if v, loaded := c.recheckPending.Load(key); loaded {
		if pending := v.(time.Time); pending.After(now) && !pending.After(deadline) {
			return
		}
	}
	c.recheckPending.Store(key, deadline)
	// A recheck is a patient settle check, like the resync's own Observe. The look after a write is not: somebody
	// created or changed the object and waits for its Ready. In the resync's row it comes after one look at every
	// other object of the kind, which takes minutes when there are thousands. There is one per write, so it cannot
	// hold the resync up.
	priority := LowPriority
	if postWrite {
		priority = NormalPriority
	}
	c.queue.AddWithOpts(priorityqueue.AddOpts{
		After:       d,
		RateLimited: false,
		Priority:    priority,
	}, ctrlevent.Event{EventType: ctrlevent.Observe, ObjectRef: ref, QueuedAt: now, PostWrite: postWrite})
}

// createSuperseded reports whether an external create succeeded after a Create event was queued.
//
// THE GRANULARITY DECIDES THE COMPARISON. The succeeded marker is written with second precision
// (markerTime, RFC3339) and so is truncated DOWN: a create that succeeded at 10:00:00.9 reads
// 10:00:00. QueuedAt is not truncated. A Create queued at 10:00:00.4 and a success at 10:00:00.9
// would compare as "success before the event" with a plain Before, and the superseded Create would
// run. So the event's time is truncated to the second as well, and a success in the same second as
// the queueing counts as after it. The cost of the opposite error is bounded: a genuine Create
// queued in the same second as a success runs as an Observe, finds the resource absent and queues
// a follow-up Create; one stamped a second later runs. The cost of this error is a duplicate
// external create, which cannot be taken back.
//
// A zero QueuedAt (an event built without one) or an unset marker never supersedes.
func createSuperseded(queuedAt, succeeded time.Time) bool {
	if queuedAt.IsZero() || succeeded.IsZero() {
		return false
	}
	return !succeeded.Before(queuedAt.Truncate(time.Second))
}
