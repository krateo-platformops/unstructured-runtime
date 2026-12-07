---
type: API
title: unstructured-runtime — ready-reasons.json, with since, meaning and why
description: Human table behind docs/ready-reasons.json, the unstructured-runtime writer table of condition reasons; carries since, meaning and the why of every clearsBy.
resource: github.com/krateo-platformops/unstructured-runtime
tags: [conditions, reasons, registry]
timestamp: 2026-12-05T00:00:00Z
---

# ready-reasons.json: the human table

`ready-reasons.json` is this runtime's writer table for plumbing's cross-repo registry of Ready
condition reasons (registry v1 holds Ready rows only). Its rows carry exactly `reason`, `type`, `status`, `writer` and `clearsBy`; everything
else is here. `clearsBy` is present iff `status != "True"`: `controller` (the
controller's own retry or time), `spec` (this object's spec, or the spec of one it is defined by,
must change; bumps metadata.generation), `metadata` (the object's annotations or labels must
change; does not bump metadata.generation), `outside` (a change outside Krateo objects:
credentials, remote state, a new controller version), `deliberate` (an indefinite state the owner
chose and declared), `undetermined` (the writing code does not settle it; the row is named in the
JSON's top-level `_undetermined` as `{"routes": [...sorted, at least 2 distinct of controller, spec, metadata, outside], "why": "..."}`, in both directions).

Provenance (also in the JSON's `_fields`): `type`, `status`, `reason` and `writer` are
test-checked, because `reasons_table_test.go` calls every constructor and compares what it returns;
`clearsBy` is hand-asserted and checked only cross-repo, and so are `since`, `meaning` and `why`
below. The local test checks this table's (type, status, reason) set against the JSON and that every
not-True row has a non-empty why, not that the why is right.

## Ready rows (the registry)

These are exactly the JSON's rows: every Ready reason the runtime's own passes WRITE. A row asserts
"this repo constructs this condition", so a reason whose constructor the runtime exports but never
calls has no row here (see the next section).

### Constructors exported for handlers (not runtime-written, no row)

`condition.Available`, `condition.Unavailable` and `condition.ZeroEvidence` exist so a handler (or
the cdc) can return them in `Observation.Conditions`. No non-test code in this runtime calls them
(declared, never written), so they are not rows of this writer: a handler's write belongs in the
handler's own file, with its repo as writer. Their meaning, for the handlers that use them:

- `Ready=True/Available` (since v0.0.1): observed available.
- `Ready=False/Unavailable` (since v0.0.1): observed and found sick; re-assessed on every observe.
- `Ready=Unknown/ZeroEvidence` (since v1.6.0): readiness could not be assessed at all, every signal
  the controller reads was absent; not unhealthy and not transient.

| type | status | reason | clearsBy | since | meaning | why |
|---|---|---|---|---|---|---|
| Ready | True | ReconcilePaused |  | v1.7.3 | The object carries krateo.io/paused. Ready keeps True (a paused object is still available, only not converging) and the reason says the value is the last one observed and is not being refreshed. |  |
| Ready | True | UpdateNotDeclared |  | v1.38.0 | The external resource exists and works but has drifted, and the handler's API declares no update verb, so the drift is not corrected. Nothing is broken. |  |
| Ready | False | CreateNotDeclared | undetermined | v1.38.0 | The external resource is absent and the handler's API declares no create verb, so nothing can create it whatever krateo.io/management-policy says. | Not controller: DeclaredVerbs is asked once per pass (worker.go createNotDeclared, ~L1617) and the answer does not change between passes, so a retry returns the same verdict forever. Not metadata: the object's annotation cannot override it (Why() names NotDeclared ahead of ByPolicy). Who declares the verb differs by handler, and the reason is the same in both shapes: for a rest-dynamic-controller handler the verbs come from the RestDefinition (spec: a definition edit clears it), for a compiled handler from the controller's own code (outside: only a new controller version clears it). Listed in the JSON's `_undetermined` as `Ready/CreateNotDeclared`.
| Ready | False | CreateOutcomeUnanswerable | metadata | v1.40.0 | A create was started (external-create-pending marker set) and the handler declared its existence check can never answer for this object. Verdict failed. | worker.go ~L950-965 writes it only for IsExistenceUnanswerable, and the comment states re-running the check cannot help and that it never escalates; a human verifies absence and removes the marker or deletes the object. Metadata: the remedy is removing the krateo.io/external-create-pending marker. |
| Ready | False | CreateOutcomeUnknown | controller | v1.21.0 | A create was started and the existence check failed this pass, so the runtime refuses to act rather than create twice. Checked again on every resync. | worker.go ~L990-997 and ~L915-921 (transient existence failure): the next resync re-runs the existence check and a later answer clears it with no outside action. If it outlasts CreateOutcomeUnresolvedAfter it is replaced by CreateOutcomeUnresolved. |
| Ready | False | CreateOutcomeUnresolved | metadata | v1.37.0 | CreateOutcomeUnknown that has outlasted Options.CreateOutcomeUnresolvedAfter, measured from the pending marker's timestamp. Makes no promise of clearing by itself. | createoutcome_escalation.go ~L176-188: written once the bound has passed. A check can still answer on a resync, but the state promises nothing: the message gives a human both ways out (verify absence and remove the marker, or delete the object), so the class is the one the state asks for, not the one that might happen. Metadata, not controller: the escalation is the runtime's own verdict that it no longer expects the state to resolve, so a later resync that happens to answer is incidental, not an expected controller route. The remedy is removing the krateo.io/external-create-pending marker (an annotation edit, which does not bump metadata.generation). |
| Ready | False | CreateWithheldByPolicy | undetermined | unreleased (after v1.44.0, #167) | The external resource is absent and krateo.io/management-policy does not allow create, so nothing creates it until a person changes the annotation or the resource appears. | createwithheld.go createWithheldReady, written from worker.go ~L1634 and ~L1738: the decision is `meta.ManagementDecisionFor(el, declaredVerbs)`, and its only refusal input is the object's own krateo.io/management-policy annotation (a missing declared verb is CreateNotDeclared, not this). A retry while the resource is still absent reproduces it. Two routes clear it (unstructured-runtime#182, retract.go causeGone): an annotation edit that allows create (metadata; it does not bump metadata.generation, so it is not spec), and, under observe-only, the resource being created outside Krateo and then observed (outside): the cause is "absent AND create withheld", so a pass that observes the resource as existing retracts the refusal to Unknown/NotObserved. The message names the annotation value that allows create. Previously metadata only. Listed in the JSON's `_undetermined` as `Ready/CreateWithheldByPolicy`.
| Ready | False | Creating | controller | v0.0.1 | A create is in progress or the last create or update attempt failed and will be retried. | worker.go ~L920, ~L1740, ~L1843, ~L1901: written beside Synced=ReconcileError for a failed create or update, which the queue retries with backoff; a later success overwrites it. |
| Ready | False | Deleting | controller | v0.0.1 | The object is being deleted, or the last delete attempt failed. | worker.go ~L1479 and ~L2127, ~L2152: the delete is retried by the queue; the object leaves when it succeeds. |
| Ready | False | DeletionWaitsOnCreateOutcome | metadata | v1.37.0 | The object is being deleted while its create-pending marker is still unanswered, so the finalizer is held. The runtime never releases a finalizer because of this report. Verdict failed. | createoutcome_escalation.go ~L173-188: set with no bound; the finalizer is held until the check answers or a human removes the marker, and the runtime deliberately does not release it. Treated like CreateOutcomeUnresolved. Metadata, not controller: the remedy is removing the krateo.io/external-create-pending marker; a resync that happens to answer the check is incidental, not an expected controller route. |
| Ready | Unknown | ObserveFailed | controller | v1.7.6 | The observation itself did not complete, so nothing assessed this resource's health. Written beside Synced=ReconcileError. | worker.go ~L1451 and ~L1481: the observe is retried by the queue; a later successful observe overwrites it. |
| Ready | Unknown | NotObserved | controller | unreleased (unstructured-runtime#172) | The runtime has no current verdict: a Ready it wrote itself (ReconcilePaused, CreateWithheldByPolicy, CreateNotDeclared, UpdateNotDeclared) was retracted by a pass that is not short-circuited by the pause and did not re-derive it, its cause being gone. Written without status.observedGeneration and without status.observedAnnotationsDigest. Consumers read it as converging. | retract.go: the handler's next Observe sets Ready and replaces it; the controller's own next pass clears it. |
| Ready | Unknown | ReconcilePaused | deliberate | unreleased (after v1.44.0, core-provider#831) | The object carries krateo.io/paused AND its spec has changed since the last pass judged it (metadata.generation is ahead of status.observedGeneration), or Ready was already stored this way. The change is not applied while the pause lasts, so Ready=True would be a verdict about a spec the object no longer has. The runtime stamps status.observedGeneration in the same patch; it stays Unknown until the annotation is removed. The True row above is the pause with nothing pending. | The owner set krateo.io/paused and removing it is their choice: an indefinite state the owner declared, not a retry (pausedReady in pkg/controller/observedgeneration.go). A stored Unknown/ReconcilePaused keeps it pending after the stamp makes the generations equal, so only removing the annotation clears it; retrying does not. |

## Synced rows (NOT part of the registry)

The runtime also writes Synced conditions. They are listed for humans and checked against the
constructors, but the registry does not hold them. `clearsBy` here is informal.

| type | status | reason | clearsBy | since | meaning | why |
|---|---|---|---|---|---|---|
| Synced | True | ReconcileSuccess |  | v0.0.1 | The last reconcile pass completed. |  |
| Synced | False | ReconcileError | controller | v0.0.1 | The last reconcile pass returned an error; the message carries it. | Written beside a failed Ready write in worker.go (many sites); the queue retries the pass with backoff and a later successful pass writes ReconcileSuccess. |
| Synced | False | ReconcilePaused | deliberate | v0.0.1 | Reconciliation is paused by krateo.io/paused. No pass ran. | worker.go ~L665: the owner set krateo.io/paused and removing it is their choice; an indefinite state the owner declared, not a retry. |
| Synced | False | ReconcileDeferred | controller | v1.8.0 | The runtime chose not to call the handler this pass, because an endpoint's rate limit or the runtime's own concurrency limit holds the call back. | worker.go deferPass (~L1278): the deferral is re-evaluated on the retry the governor schedules (RequeueAfter), so time alone clears it. |
| Synced | False | ManagementPolicyInvalid |  | v1.31.0 | krateo.io/management-policy does not parse; the runtime acts on nothing (observe only). Replaces ReconcileSuccess/ReconcileError. | policysynced.go policySynced writes it on every pass while krateo.io/management-policy is invalid. A retry reproduces it. The owner clears it by correcting that annotation on the object itself. Not classified: the registry holds Ready rows only. |
| Synced | False | DeletionPolicyInvalid |  | v1.31.0 | krateo.io/deletion-policy is neither delete nor orphan; the external resource is kept on delete. | policysynced.go policySynced writes it on every pass while krateo.io/deletion-policy is invalid. A retry reproduces it. The owner clears it by correcting that annotation on the object itself. Not classified: the registry holds Ready rows only. |
| Synced | Unknown | NotObserved |  | unreleased (unstructured-runtime#172) | The pass that retracted a runtime-owned Ready had no Synced outcome of its own to write and replaced the stored Synced=False/ReconcilePaused, so a paused Synced does not sit beside Ready=Unknown/NotObserved. | retract.go: not a failure and not a verdict; the same pass or the next one that writes its own Synced replaces it. |
