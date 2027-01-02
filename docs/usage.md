---
type: Usage
title: unstructured-runtime — usage
description: go get + the minimal code from zero to a running controller; the ExternalClient contract.
resource: github.com/krateo-platformops/unstructured-runtime
tags: [go-get, builder, external-client]
timestamp: 2026-08-07T00:00:00Z
---

# Usage

This is a Go library, consumed with `go get` — there is no image, chart or CLI.

```sh
go get github.com/krateo-platformops/unstructured-runtime
```

Requires Go `1.25` (see [go.mod](../go.mod)). The module path is
`github.com/krateo-platformops/unstructured-runtime`.

## From zero to a running controller

Three steps: implement `ExternalClient`, build a controller for your GVR with
the builder, run it.

```go
package main

import (
	"context"

	"github.com/krateo-platformops/unstructured-runtime/pkg/controller"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/builder"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

type myClient struct{}

func (c *myClient) Observe(ctx context.Context, mg *unstructured.Unstructured) (controller.ExternalObservation, error) {
	// Pure read of external state. NEVER write mg here (see overview.md).
	return controller.ExternalObservation{ResourceExists: true, ResourceUpToDate: true}, nil
}
func (c *myClient) Create(ctx context.Context, mg *unstructured.Unstructured) error { return nil }
func (c *myClient) Update(ctx context.Context, mg *unstructured.Unstructured) error { return nil }
func (c *myClient) Delete(ctx context.Context, mg *unstructured.Unstructured) error { return nil }

func main() {
	cfg, err := builder.GetConfig() // in-cluster; or build a *rest.Config yourself
	if err != nil {
		panic(err)
	}
	ctrl, err := builder.Build(context.Background(), builder.Configuration{
		Config:       cfg,
		GVR:          schema.GroupVersionResource{Group: "samples.krateo.io", Version: "v1", Resource: "samples"},
		ProviderName: "sample-provider", // the event-recorder source name
	})
	if err != nil {
		panic(err)
	}
	ctrl.SetExternalClient(&myClient{})
	_ = ctrl.Run(context.Background(), 2) // blocks until ctx cancel, then drains
}
```

The builder wires sane defaults for everything (queue, rate limiter, event
recorders, pluralizer, no-op logger, disabled metrics server); every knob is a
`builder.With…` functional option — the full list is in
[configuration](./configuration.md). For out-of-cluster runs, build the
`*rest.Config` from a kubeconfig instead of `builder.GetConfig()` — the
[quickstart example](../examples/quickstart/main.go) does exactly that.

## The ExternalClient contract

- **Non-blocking and idempotent** (`pkg/controller/controller.go:44-48`):
  `Create` must tolerate being called again after a success whose marker was
  lost; `Delete` must not error when the resource is already gone.
- **`Observe` is a pure read.** It must never write the managed CR: a write
  inside `Observe` can 409 under concurrent modification and permanently wedge
  the incomplete-create recovery. Persist deterministic metadata in
  `Create`/`Update` instead. Rationale and history:
  [overview](./overview.md#observe-must-be-side-effect-free).
- Return errors as-is; the runtime sets conditions, emits events and retries
  through the rate limiter (up to `MaxRetries`, default 5).
- **When the existence check cannot answer** (the incomplete-create recovery, while
  `krateo.io/external-create-pending` is the newest create marker), say which kind
  of "cannot":
  - **transient**, wrap the error with `controller.ExistenceUndetermined`: a 5xx,
    a timeout, an async operation still in flight, a resource reported Pending.
    Ready is `Creating`, the error is returned and the check runs again with
    backoff.
  - **permanent**, wrap it with `controller.ExistenceUnanswerable` (since v1.32.0,
    #119): the check can NEVER answer for this object, e.g. the read needs a
    server-assigned id that was never recorded and the kind declares no lookup.
    - Not being deleted: the object stays stopped, with the marker kept and no
      create retried, so no duplicate can be made. Ready is
      `False/CreateOutcomeUnanswerable` (it was `CreateOutcomeUnknown`; the
      message is unchanged), which does not clear by itself and never escalates
      to `CreateOutcomeUnresolved`. Its message names the two ways out:
      verify by hand and remove `krateo.io/external-create-pending`, or delete
      the object.
    - Being deleted: no `DeletionWaitsOnCreateOutcome` is reported; the finalizer is released **without** calling `Delete`. The
      external resource, if one was created, is kept, and a Warning event
      `ExternalResourceKeptExistenceUnanswerable` says so. Before, `kubectl
      delete` hung on such an object for ever.
  - **unmarked**, the default: `False/CreateOutcomeUnknown` (which now means only
    this incomplete, checked-again state), waiting until the
    check answers, on reconcile and on delete alike.
  - **an unanswered check does not wait unreported** (since #140), for the
    marked-transient and the unmarked kinds alike (not the permanent one above):
    - Not being deleted, once `krateo.io/external-create-pending` is older than
      `Options.CreateOutcomeUnresolvedAfter` (default 15m, not measured against
      any vendor; 0 means the default; negative or above 24h is refused; builder:
      `WithCreateOutcomeUnresolvedAfter`): `Ready=False/CreateOutcomeUnresolved`.
      Its message states the marker's age, says a "no match" is not proof of
      absence (the API may compare identifiers differently, for example by case or
      normalisation), and gives both ways out: correct the object's identifier if
      the resource exists under another form; or, once verified absent, set
      `krateo.io/deletion-policy: orphan` and delete an object that is not wanted
      any more (no further call to the external system), or remove the annotation
      if it is still wanted (which enqueues a create). It promises no self-clearing.
    - Being deleted, on the first pass that sees the `deletionTimestamp`, at any
      marker age: `Ready=False/DeletionWaitsOnCreateOutcome`, with the same ways
      out (setting `orphan` releases it at once). The finalizer is **never** released because of this report.
    - One Warning event (same reason name) and one Info log line per transition
      (`create outcome escalated` / `deletion waiting on create outcome`, keys
      `object`, `reason`, `pendingSince`, `pendingAge`, `bound`). Repeats of an
      unchanged event show as `series.count`. Both reasons are `failed` for a
      consumer; neither changes the marker or what the runtime does.
    - The check answering (exists or absent) ends both; Ready on the resumed pass
      is the handler's, as always.

## Operating a resource under this runtime

The runtime reads these annotations on every managed CR (`pkg/meta/meta.go`; the two policy
annotations are defined by plumbing's `managementpolicy` package, shared with provider-runtime):

| Annotation | Meaning |
|---|---|
| `krateo.io/paused: "true"` | pause reconciliation (condition `ReconcilePaused`; Ready is `Unknown/ReconcilePaused` while a spec change is pending, see `status.observedGeneration` below); remove to resume |
| `krateo.io/deletion-policy: orphan\|delete` | on CR delete, leave or delete the external resource (default: delete). Any other value (`orphaned`, `Orphan`, ...) **keeps** it |
| `krateo.io/management-policy` | the verbs the runtime may perform: a comma-separated set such as `observe,create`, or one of `default`, `observe`, `observe-create-update`, `observe-delete` (below) |
| `krateo.io/external-name` | name of the resource on the external system |
| `krateo.io/external-create-pending\|-succeeded\|-failed` | the create handshake — **managed by the runtime**; deleting `-pending` by hand queues a fresh Create (recovery lever). Values are RFC3339 in **UTC**, second precision (since v1.28.2; earlier versions wrote the process's local offset). **Compare parsed times, never strings**: an older value may carry an offset, and markers already on an object are never rewritten, so across an upgrade from v1.28.1 or earlier one object can hold a pending marker at `+01:00` beside a clearer at `Z`, the very pair a string compare misorders |
| `krateo.io/traceparent`, `krateo.io/tracestate` | W3C trace context continued across the composition tree |

### What each management policy does

Since #110 Phase 0, create and update honour the policy, as delete always did. Before that, only
delete honoured it: a resource annotated `observe` was still created and updated. The outcomes
mirror provider-runtime's managed reconciler and are pinned by `pkg/controller/testdata/management-policy-table.tsv`
(policy × deletion policy × state):

Since #110 D1 the value is a **set of verbs**, comma-separated, in any order, from `observe`,
`create`, `update`, `delete`: `observe,create` means "observe and create, never update or
delete". `observe` is always implied (D3), so `create` means `observe,create`. The four historical
values are aliases for their sets: `default` = all four, `observe-create-update`, `observe-delete`,
`observe`.

| policy | absent | drifted | on CR delete |
|---|---|---|---|
| `default` (or unset) | create | update | delete, or orphan with `deletion-policy: orphan` |
| `observe-create-update` | create | update | orphan |
| `observe,create` (or `create`) | create | nothing, `Synced=True` | orphan |
| `observe-delete` | nothing, `Synced=True` | nothing, `Synced=True` | delete, or orphan with `deletion-policy: orphan` (D5: orphan always wins; before v1.30.0 it deleted anyway) |
| `observe` | `Synced=False/ReconcileError` "external resource does not exist", `ExternalResourceAbsentUnderPolicy` event (v1.28.1; v1.28.0 used `CannotObserveExternalResource`, the generic observe-error reason) | nothing, `Synced=True` | orphan |

A withheld verb is withheld whichever way it arrives: from the observe pass, from a CR update
(dispatched as `Update` by default), or from removing `krateo.io/external-create-pending`. It is
dispatched as Observe instead.

A value that does not parse (an unknown verb such as `observe-create` or `creat`, or a stray comma)
**acts on nothing** (D2): it is treated as `observe`, so nothing is created, updated or deleted. A
typo meant to restrict never widens into full management. It is **reported** as
`Synced=False/ManagementPolicyInvalid`, whose message names the annotation and the bad token, on
every pass (since v1.31.0; before, an absent resource read `Synced=False/ReconcileError`).

An unrecognised `krateo.io/deletion-policy` (`orphaned`, `Orphan`, ...) **keeps** the external
resource on delete, and is reported as `Synced=False/DeletionPolicyInvalid` on **every** pass while it
is set, not only while deleting, so the typo shows before the delete it decides (Diego, 2026-11-21).

**Synced precedence** (Diego, 2026-11-21): `ManagementPolicyInvalid` replaces whatever the pass
concluded (`ReconcileSuccess` or `ReconcileError`); otherwise `DeletionPolicyInvalid` does; when both
are invalid the `ManagementPolicyInvalid` message also names the deletion-policy problem. The pass's
own error is still returned (same backoff) and its events still fire, e.g.
`ExternalResourceAbsentUnderPolicy`. `ReconcilePaused` and `ReconcileDeferred` keep their reasons: no
pass ran. Both reason literals are plumbing `managementpolicy`'s, shared with provider-runtime.

**`Delete` is called only for an object that has a `deletionTimestamp`**, and with the object it was asked for.

**Deleting an object whose external resource is already absent** still calls the handler's
`Delete` whenever the policy allows delete (the `deleting-absent` rows of the table), so the
handler, which alone can tell "verified gone" from "could not determine", decides when the
finalizer goes. This is unstructured-runtime's contract (Diego, 2026-11-21, #110); provider-runtime
instead removes the finalizer without a `Delete`.

### Declaring the API's verbs: `VerbDeclarer` (#110, D8)

A handler may also implement `VerbDeclarer.DeclaredVerbs(ctx, obj)`, returning the verbs its API
supports. The runtime intersects them with the object's `krateo.io/management-policy` itself, asking
once per pass per object. `nil` (or not implementing the interface) means "no verb information": the
policy alone decides, as before. A non-nil empty set declares none. An error means the pass cannot
decide: it is returned and nothing acts.

A verb the API does not declare is withheld whatever the annotation says, and reported by the verb
(plumbing `managementpolicy`'s literals; not-declared wins over the by-policy reasons):

| state | report |
|---|---|
| absent, create not declared | `Ready=False/CreateNotDeclared`, Synced=True, nothing created |
| drifted, update not declared | `Ready=True/UpdateNotDeclared`, Synced=True, nothing updated |
| deleting, delete not declared | external resource kept, Warning event `DeleteNotDeclared`, finalizer released |

Only the API's author can change these, by declaring the verb; the annotation cannot.

When the API declares the verb but the annotation withholds create on an absent resource (`observe`,
`observe-delete`, `observe,update`, ...), the object reports `Ready=False/CreateWithheldByPolicy`
(#110 D4; message names the annotation value and how to allow create), alongside Synced
(`Synced=False/ReconcileError` for observe-only, which also returns the error; `Synced=True` otherwise).
A handler that already returned Ready=False/CreateWithheldByPolicy keeps its own message; any other
handler Ready for that pass is replaced. The runtime writes no `status.observedGeneration` on these passes.

## `status.observedGeneration` (core-provider#831)

`status.observedGeneration` means "the generation the stored conditions describe, refusals included".
A reader that trusts Ready once `observedGeneration == metadata.generation` (plumbing's helm4 Krateo
reader does) reads a false green if the stamp lands without its Ready, so the runtime only ever writes
the stamp **in the same status patch as the conditions it describes**, and never lowers it.

- **Handlers opt in.** `ExternalObservation.ObservedGeneration` and `CreateResult.ObservedGeneration`
  (an `int64`; zero is no stamp, which every existing handler keeps). It is written with the returned
  `Conditions`, and only when they carry a `Ready`; otherwise the stamp is dropped. Set it only on a
  pass that judged the spec, not on a transient error, `Creating`, `ObserveFailed` or `Deleting`.
  `Update` returns no result, so it has no hook.
- **The runtime stamps its own verdicts**, `Ready=False/CreateNotDeclared` and
  `Ready=True/UpdateNotDeclared`, with `metadata.generation`, on the condition and on the status.
- **The pause.** While `krateo.io/paused` is set and a spec change is pending behind it
  (`metadata.generation` ahead of `status.observedGeneration`), Ready is
  `Unknown/ReconcilePaused` and the generation is stamped in the same patch; the message says the
  latest change is applied when the pause is removed. A stored `Ready=Unknown/ReconcilePaused` keeps
  counting as pending after the stamp makes the generations equal, until the annotation is removed.
  With nothing pending, Ready stays `True/ReconcilePaused` with no stamp.
- **Conditions keep their own `observedGeneration`.** `GetConditions` used to drop
  `metav1.Condition.ObservedGeneration`, so `SetConditions` erased it on the next write; it now
  round-trips.

## `status.observedAnnotationsDigest` and the watched annotations (judged-annotations stamp)

A Ready verdict can be refuted by an annotation edit (a management-policy fix, a pause, a removed
`external-create-pending`), and an annotation edit bumps no `metadata.generation`, so
`observedGeneration == generation` cannot prove a verdict postdates it. Plumbing
(`conditions.JudgedAnnotations()`, v1.129.0) lists the 13 annotation keys a verdict depends on, and
`conditions.JudgedAnnotationsDigest` hashes the ones present. A writer stamps
`status.observedAnnotationsDigest` with that digest in the **same status patch as the Ready**; a
reader treats a stamp that differs from the digest of the live annotations as "not yet re-judged".

**The watch set (rule 4).** The default watched annotations (`controller.DefaultWatchAnnotations`, what
the builder starts from) cover every judged key, `OnAny` -> `Observe`, so an annotation-only edit of any
of them queues a re-judgement. The list is plumbing's: a key added there is watched here without a
change. `krateo.io/external-create-pending` keeps its `OnDelete` -> `Create` entry, registered first, and
gains an `OnAny` -> `Observe` one (`AnnotationEvents.AddDistinct`): the update handler returns on the
first entry that triggers, so removing the marker still queues Create exactly as before and any other
change queues Observe. `WithWatchAnnotations` still adds keys; passing a judged key replaces that key's
entries (the caller's explicit choice).

**What stamps (rule 2b).** A pass stamps iff it writes a Ready (or deliberately keeps one):

| Pass | Stamp |
|---|---|
| handler returns `Conditions` with a `Ready` and `ObservedAnnotationsDigest` (Observe, and `CreateResult` on success or not-requested) | the handler's digest, in the same patch |
| `CreateNotDeclared`, `UpdateNotDeclared`, `CreateWithheldByPolicy` written by the runtime | digest of the object Observe was handed |
| the annotation pause (both branches: Ready kept True, or Unknown while a spec change is pending) | digest of the object the pass fetched and judged |
| Synced-only writes (up-to-date pass with no handler Ready, a successful update, a withheld update) | none |
| error and deferral passes: failed Observe, failed create (even beside the handler's own Ready), rate-limit deferral, verb-declaration error | none |
| Deleting passes | none |

`tools.UpdateOptions.ObservedAnnotationsDigest` carries it into `PatchStatusConditions`, which writes it
only when the conditions it sends include a Ready.

**The stamp describes the latest Ready write (rule 2d).** A pass that sets a Ready WITHOUT a digest (a
handler that has not adopted the hook, the runtime's Creating, ObserveFailed, Deleting, ...) removes
`status.observedAnnotationsDigest` in the same request (a JSON merge-patch `null`), so a stamp from an
earlier pause or refusal never outlives the Ready it described. A pass that does not set a Ready
(Synced-only, ReconcileError) leaves it untouched, even though `PatchStatusConditions` re-sends the full
stored conditions array, Ready included: the signal is explicit (`UpdateOptions.WritesReady`, set by the
call site that set the Ready), never inferred from the body.

**Handlers (the hook).** Set `ExternalObservation.ObservedAnnotationsDigest` (or
`CreateResult.ObservedAnnotationsDigest`) to `conditions.JudgedAnnotationsDigest(judged.GetAnnotations())`,
where `judged` is the object your Observe was handed (plus any listed key you wrote yourself during the
pass). Empty is no stamp. Never compute it from an object you re-fetched afterwards.

**Never from a re-fetched object (rule 2).** `handleObserve` re-fetches after Observe to have a fresh
write target. The digest the runtime stamps is taken before Observe runs and carried to the write, so a
person's edit between the judgement and the write leaves `stamp != live` (the reader waits, and the
watched edit queues a re-judgement) and never `stamp == live`. A verdict decided from the re-fetched
object (the management-policy refusals read its annotations) is newer than the stamp at worst, never
older.

**Listed keys the runtime writes (rule 2c).** `external-create-pending`, `-succeeded` and `-failed` are
listed. They are written before the stamping status write and take a new value once per create attempt,
never per pass. They are watched for a person's edit, but the runtime's OWN write of one queues no
annotation event: a change is acted on at once, so each attempt's marker write would become
an immediate Observe that finds a not-yet-visible resource and queues a second Create ahead of the
confirmation Observe and the error backoff (measured: 2 create calls in 10s instead of 1 on a handler that
never converges). The runtime records each marker value before it writes it (`noteOwnMarker`), and the
UpdateFunc skips a trigger whose new value is exactly that record; a removal, a changed value and a value
the runtime did not write still trigger. A handler's stamp on a create result cannot include the markers
the runtime writes after the handler returns, so it reads `stamp != live` until the next Observe (the
post-write confirmation, a retry or the resync) re-stamps: fail-safe, the reader waits.

## Condition reasons: the writer table

`docs/ready-reasons.json` (`schemaVersion`, `writer`, `reasons`; the human table with since, meaning and why is `docs/ready-reasons.md`) is this runtime's machine-readable table of every Ready condition its own passes
write (type, status, reason). Constructors exported only for handlers (`Available`, `Unavailable`, `ZeroEvidence`) are not rows: no runtime code calls them, the `unstructured-runtime` writer's contribution to the cross-repo
registry of Krateo condition reasons that plumbing assembles. Each row carries exactly
`reason`, `type`, `status`, `writer` and `clearsBy`; `since`, `meaning` and `why` are in the md table.

- `clearsBy`, **present if and only if `status != "True"`** (the registry holds Ready rows only; the Synced rows are in the md table for humans):
  - `controller`: clears by the controller's own retry or time;
  - `outside`: needs a change outside Krateo objects (credentials, remote state, a new controller version);
  - `spec`: needs a change to this object's spec, or the spec of one it is defined by;
  - `metadata`: needs a change to the object's annotations or labels (does not bump `metadata.generation`);
  - `deliberate`: an indefinite state the owner chose and declared (never "we gave up");
  - `undetermined`: the writing code does not settle it; the row is named in the JSON's top-level `_undetermined` (`Type/reason` to exactly `{"routes": [...], "why": "..."}`: at least 2 distinct sorted routes from controller, spec, metadata, outside, and a non-empty why).
- `why` (in the md table) on every not-True row: the code path, and whether a retry alone ever succeeds.

`pkg/tools/unstructured/condition/reasons_table_test.go` calls every constructor and fails when a
row's type, status or reason differs from what a constructor returns, when a constructor the runtime
writes (references from non-test code under `pkg/`) has no row, when a row has no constructor or its
constructor is never written by the runtime, or when the `clearsBy` rule, its enum or `writer` is violated. A new
constructor therefore needs a row in the table and an entry in the test's constructor table.

## Who consumes it

Krateo's `composition-dynamic-controller` (the per-CompositionDefinition
controller deployed by
[core-provider](https://github.com/krateo-platformops/core-provider)) is the
primary consumer — every Krateo composition reconciles through this runtime.
