package controller

import (
	"context"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/krateo-platformops/plumbing/kubeutil/event"
	"github.com/krateo-platformops/plumbing/managementpolicy"
	"github.com/krateo-platformops/unstructured-runtime/pkg/logging"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools"
	unstructuredtools "github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// createOutcomeUnresolvedAfter is the DEFAULT bound after which an unanswered
// krateo.io/external-create-pending escalates from CreateOutcomeUnknown to CreateOutcomeUnresolved
// (#140). A controller's bound is Options.CreateOutcomeUnresolvedAfter, resolved into
// Controller.createOutcomeUnresolvedAfter; the decision path reads that, never this. NOT measured
// against any vendor.
const createOutcomeUnresolvedAfter = 15 * time.Minute

// createIncompleteMessage is errCreateIncomplete, or its no-delete variant when the object's management
// decision does not allow Delete: the same decision the verb gate uses, so the message cannot claim a
// wait the gate does not impose.
func createIncompleteMessage(mgmt managementpolicy.Decision) string {
	if mgmt.May(managementpolicy.Delete) {
		return errCreateIncomplete
	}
	return errCreateIncompleteNoDelete
}

// createPendingUndeterminedMessage is the same choice for errCreatePendingUndetermined.
func createPendingUndeterminedMessage(mgmt managementpolicy.Decision) string {
	if mgmt.May(managementpolicy.Delete) {
		return errCreatePendingUndetermined
	}
	return errCreatePendingUndeterminedNoDelete
}

// maxCreateOutcomeUnresolvedAfter is the longest Options.CreateOutcomeUnresolvedAfter New accepts: the
// same cap as the recovery grace period, so a unit mistake cannot disable the escalation for days.
const maxCreateOutcomeUnresolvedAfter = 24 * time.Hour

// Log lines that mark each transition (Info, stable msg, so a harness can time transitions from the
// log instead of sampling). Keys on both: "reason" (the Ready reason entered), "pendingSince" (the
// marker's RFC3339 timestamp), "pendingAge" (a time.Duration string at the transition), "bound" (the
// controller's CreateOutcomeUnresolvedAfter; recorded for the deleting reason too, where it is NOT
// applied), "object" (namespace/name), plus the kind, apiVersion, name and namespace the pass logger
// already carries.
const (
	logCreateOutcomeEscalated         = "create outcome escalated"
	logDeletionWaitingOnCreateOutcome = "deletion waiting on create outcome"
)

// The two ways out, shared by both messages.
const waysOut = "A \"no match\" is not proof of absence: the API may compare identifiers differently (for example by case or normalisation). " +
	"Two ways out: (a) if the resource exists under another form, correct this object's identifier; " +
	"(b) if you have verified that it does not exist, remove the " + meta.AnnotationKeyExternalCreatePending +
	" annotation, "

// The way out that creates nothing, for an object nobody wants any more.
const orphanAnnotation = meta.AnnotationKeyDeletionPolicy + ": " + meta.DeletionPolicyOrphan

const (
	// msgCreateOutcomeUnresolved: first %s = marker timestamp, second = age. It makes no promise to
	// clear: an answer ends the state, and the text says so without promising one.
	msgCreateOutcomeUnresolved = "the create outcome is unresolved: " + meta.AnnotationKeyExternalCreatePending +
		" was set at %s (%s ago) and no existence check since has determined whether the external resource exists. " +
		"Checks continue on every resync, and an answer ends this state; until then reconciliation and deletion wait. " +
		waysOut + "which enqueues a create. If it does not exist and the object is not wanted any more, set " + orphanAnnotation +
		" and delete it instead: it is released without another call to the external system, and whatever exists there is kept."
	// msgCreateOutcomeUnresolvedNoDelete is the same for an object that may not be deleted: its deletion
	// does not wait (the verb gate releases the finalizer first), so the text says that instead.
	msgCreateOutcomeUnresolvedNoDelete = "the create outcome is unresolved: " + meta.AnnotationKeyExternalCreatePending +
		" was set at %s (%s ago) and no existence check since has determined whether the external resource exists. " +
		"Checks continue on every resync, and an answer ends this state; until then reconciliation waits " +
		"(deleting this object releases it immediately and keeps the external resource, because its management policy or API declares no delete). " +
		waysOut + "which enqueues a create."
	msgDeletionWaitsOnCreateOutcome = "deletion is blocked: this object is being deleted while " + meta.AnnotationKeyExternalCreatePending +
		" (set at %s, %s ago) is still unanswered, so whether the external resource exists is unknown. " +
		"The finalizer is not released on its own, because the resource may exist and would be left behind. " +
		waysOut + "after which deletion proceeds. Or, also once verified, set " + orphanAnnotation +
		": it is released without another call to the external system, and whatever exists there is kept."
	causePrefix = " Last check: "

	// maxConditionCauseBytes bounds the handler's error text in a condition message. An event gets
	// what is left of maxEventMessageBytes instead.
	maxConditionCauseBytes = 1024
)

// formatMarkerAge renders d in whole units, rounded DOWN (a marker 17m40s old is "17m"). A negative d
// (clock skew) reads as "0m".
func formatMarkerAge(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	m := int64(d / time.Minute)
	switch {
	case m >= 24*60:
		return fmt.Sprintf("%dd%dh", m/(24*60), (m%(24*60))/60)
	case m >= 60:
		return fmt.Sprintf("%dh%dm", m/60, m%60)
	}
	return fmt.Sprintf("%dm", m)
}

// truncateBytes cuts s to at most n bytes on a UTF-8 rune boundary, ending in an ellipsis when it cut.
func truncateBytes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	const ell = "…"
	keep := n - len(ell)
	if keep < 0 {
		return ""
	}
	for keep > 0 && !utf8.RuneStart(s[keep]) {
		keep--
	}
	return s[:keep] + ell
}

// createOutcomeMessages builds the condition message and the Event message for one escalation. The
// event message is BUILT to fit maxEventMessageBytes: the fixed text comes first, then whatever room is
// left goes to the handler's error text, truncated. recordEvent's clamp is only a backstop here; a
// test asserts it is never reached, at the longest realistic inputs.
func createOutcomeMessages(format string, pending time.Time, age time.Duration, cause string) (condMsg, eventMsg string) {
	fixed := fmt.Sprintf(format, pending.UTC().Format(time.RFC3339), formatMarkerAge(age))
	condMsg, eventMsg = fixed, fixed
	if cause == "" {
		return condMsg, eventMsg
	}
	condMsg = fixed + causePrefix + truncateBytes(cause, maxConditionCauseBytes)
	if room := maxEventMessageBytes - len(fixed) - len(causePrefix); room > len("…") {
		eventMsg = fixed + causePrefix + truncateBytes(cause, room)
	}
	return condMsg, eventMsg
}

// escalateCreateOutcome is the incomplete-create branch's report when the existence check ERRORS
// (marked ExistenceUndetermined, or unmarked; a permanently-unanswerable one never reaches it) (#140).
// It reports whether it took the pass, and what the pass returns.
//
//	deleting (deletionTimestamp set)  => Ready=False/DeletionWaitsOnCreateOutcome, at once
//	age of the marker > the bound     => Ready=False/CreateOutcomeUnresolved
//	obsErr is absence-unconfirmable   => Ready=False/CreateOutcomeUnresolved at once, whatever the age (#153)
//	otherwise                         => not handled; the caller's existing report stands
//
// The deleting arm has NO bound: measured on three runs, Ready never changed during a blocked delete
// (120 s, over 180 s, over 180 s), and a delete is when an operator is watching.
//
// THIS ONLY REPORTS. It does not touch the marker, does not release a finalizer, changes no precedence
// between Undetermined, Unanswerable and unmarked, and no create/recovery decision. retErr is what the
// pass returned before (the marked branch returns its error so the queue backs off; the unmarked one
// returns nil), so only the condition, the event and the log line change.
//
// One Warning event and one Info log line per TRANSITION, decided by whether the stored Ready already
// carries the reason, and sent only after the status write succeeded: a failed write leaves the
// transition unrecorded, so the retry reports it once.
func (c *Controller) escalateCreateOutcome(ctx context.Context, el *unstructured.Unstructured, obsErr, retErr error, mayDelete bool, lg logging.Logger) (bool, error) {
	pending := meta.GetExternalCreatePending(el)
	age := time.Since(pending)

	var (
		reason   string
		format   string
		evReason event.Reason
		logMsg   string
		makeCond func(string) metav1.Condition
	)
	switch {
	case meta.WasDeleted(el):
		reason, format, evReason, logMsg = condition.ReasonDeletionWaitsOnCreateOutcome, msgDeletionWaitsOnCreateOutcome, reasonDeletionWaitsOnCreateOutcome, logDeletionWaitingOnCreateOutcome
		makeCond = condition.DeletionWaitsOnCreateOutcome
	case age > c.createOutcomeUnresolvedAfter || IsExistenceAbsenceUnconfirmable(obsErr):
		reason, format, evReason, logMsg = condition.ReasonCreateOutcomeUnresolved, msgCreateOutcomeUnresolved, reasonCreateOutcomeUnresolved, logCreateOutcomeEscalated
		if !mayDelete {
			format = msgCreateOutcomeUnresolvedNoDelete
		}
		makeCond = condition.CreateOutcomeUnresolved
	default:
		return false, nil
	}

	condMsg, eventMsg := createOutcomeMessages(format, pending, age, obsErr.Error())
	transition := unstructuredtools.GetCondition(el, condition.TypeReady, reason) == nil

	if cerr := setConditions(el, makeCond(condMsg), condition.ReconcileError(fmt.Errorf("%s", condMsg))); cerr != nil {
		lg.Error(cerr, "Cannot set condition")
		c.recordEvent(el, event.Warning(reasonCannotSetConditions, actionUpdateManagedResource, cerr))
		return true, cerr
	}
	if _, perr := c.patchStatus(ctx, el, tools.UpdateOptions{
		Pluralizer:     c.pluralizer,
		DynamicClient:  c.dynamicClient,
		WritesReady:    true,
		ConditionTypes: readySyncedTypes,
	}); perr != nil {
		lg.Error(perr, "Cannot update status")
		c.recordEvent(el, event.Warning(reasonCannotUpdateManaged, actionUpdateManagedResource, perr))
		return true, perr
	}

	if transition {
		lg.Info(logMsg,
			"object", el.GetNamespace()+"/"+el.GetName(),
			"reason", reason,
			"pendingSince", pending.UTC().Format(time.RFC3339),
			"pendingAge", age.Truncate(time.Second).String(),
			"bound", c.createOutcomeUnresolvedAfter.String())
		c.recordEvent(el, event.Warning(evReason, actionProcessEvent, fmt.Errorf("%s", eventMsg)))
	}
	return true, retErr
}
