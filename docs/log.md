---
type: Log
title: unstructured-runtime — log
description: Curated chronological history of notable changes and decisions.
resource: github.com/krateo-platformops/unstructured-runtime
tags: [history]
timestamp: 2026-08-07T00:00:00Z
---

# Log

Curated history (newest first); release notes stay on the git tags.

- **2027-01-02 — a deletion is carried out only on the object it was asked for**: events carry a
  name, so one can outlive its object. A Delete event for an object without a `deletionTimestamp` now
  runs as an Observe, also one that a watched annotation or `ActionsEvent` maps to Delete. A pass that finds another
  UID than the one it began with writes nothing to it and starts over, and `PatchStatusConditions` refuses another
  UID with `ErrStatusConflict`. A deletion that is asked for while such an event waits or runs is handled at once,
  and an object that appears while an earlier one's event waits or runs gets a look of its own. So does one that
  replaced another while the watch was cut: the informer reports that as one update, which was ignored until the next
  resync when the spec was the same.
  Handlers need no change.
- **2027-01-02 — a change is handled before periodic looks**: a changed spec moves the event that waits for the
  object to the front of the queue, or asks for one more pass after the one that runs. It also ends the pause after a
  failure, 5 times in a row per object and then once a minute. Watched annotations follow the same rule at High
  priority (Normal before) and are no longer queued once per write. A mark and its event's place in the queue change
  under one lock. `PriorityQueue` gained `Raise` and `TakeDelayed`: only a type that implements the interface outside
  this module has to add them. Handlers need no change.
- **2027-01-01 — an unanswered create names the way out that creates nothing**: the `CreateOutcomeUnknown`,
  `CreateOutcomeUnresolved` and `DeletionWaitsOnCreateOutcome` texts offered only removing
  `external-create-pending`, which creates at once. They now also name `deletion-policy: orphan` plus delete, for an
  object that is not wanted any more, after verifying at the external system. Behaviour is unchanged.
- **2026-12-26 — the look after a write comes before the periodic ones (#198)**: `Ready` follows a create or
  update through one more Observe after `PostWriteObserveAfter`. It had `LowPriority` and joined the end of the
  resync's row, so with thousands of objects of one kind it came minutes late. It has `NormalPriority` now. A
  handler's `RecheckAfter` keeps `LowPriority`: it can repeat for ever, and many of them would hold the resync up.
- **2026-12-07 — an observe-only CreateWithheldByPolicy retracts once the resource is observed (#182)**:
  the cause is "absent AND create withheld", so `causeGone` (retract.go) now also holds when this pass's
  Observe answered `ResourceExists=true`, recorded once on the pass record by `handleObserve`
  (`recordObserved`) and passed to `causeGone` explicitly. The stored refusal retracts to
  Unknown/NotObserved and the next verdict comes from the existing resource. The annotation-change
  retraction is unchanged and no other refusal's `causeGone` changes. Registry: `Ready/CreateWithheldByPolicy`
  clearsBy moves from `metadata` to `undetermined` [metadata, outside].
- **2026-12-06 — a saturation governor whose sampler is not running says so (#179)**: `LocalCause()`
  (exported interface `ratelimit.LocalCauser`, implemented by both constructors' Governor; a consumer surfaces it)
  on the saturation governor returns `causeSamplerNotStarted` while no sampler runs (never started, or
  the last `Start`'s ctx ended; a Shared governor only after its LAST starter leaves), and `""`
  otherwise or without saturation. The gate keeps enforcing the frozen capacity (no throughput
  change; `AcquireLocal` blocks, so there is no `Deferral` to carry it); the cause is logged at Warn
  when the sampler stops and once per episode by an `AcquireLocal` that has to wait. `Start` stays
  restartable.
- **2026-12-05 — judged-annotations stamp (plumbing v1.129.0)**: the default watch set covers every
  `conditions.JudgedAnnotations()` key (OnAny -> Observe; external-create-pending keeps OnDelete -> Create
  first), and `status.observedAnnotationsDigest` is written with the Ready in the same status patch: by the
  handler hook (`ExternalObservation` / `CreateResult.ObservedAnnotationsDigest`), and by the runtime for
  its own refusals and the pause, from the object judged and never a re-fetched one. See usage.md.
- **2026-11-13 — CPU saturation step measured over a 10s window (#82)**: ported
  provider-runtime v1.19.0's step. Pressure is the share of the last 10s in
  which some task waited for CPU, from cpu.pressure's cumulative `some total`,
  not the kernel's `avg10` (a 10s exponential average that kept one stall over
  the threshold for several 1s samples and halved capacity several times,
  16→1). A cut needs a whole window of evidence and the next a window after
  it; after a CPU cut capacity rises +1 per `StartupRampInterval` (2s), not
  per `RecoveryInterval`. The threshold keeps its name and default (50), now
  the 10s share. Opt-in rule (off by default in core-provider).
- **2026-08 — `v1.4.0`, module identity migration**: Go module path moved to
  `github.com/krateo-platformops/unstructured-runtime` (full org
  independence); OTLP log export (tee slog handler + `SetupOTLPLogs`).
- **2026-07 — create-pending hardening (#9)**: confirm-the-negative in the
  incomplete-create recovery — a 2-minute grace period with Low-priority
  re-observes before an absent external resource is treated as a genuine miss
  and recreated (guards eventually-consistent external APIs against
  duplicates).
- **2026-07 — graceful drain (#8)**: `Run` performs a bounded graceful drain
  of in-flight reconciles on SIGTERM (`GracefulShutdownTimeout`: default 30s,
  0 = abrupt, negative = forever), with reconcile contexts decoupled from the
  signal context so in-flight API writes complete.
- **2026-06 — KOS-1 observability**: OTel structured-JSON log handler (#4),
  then metrics resource attributes + per-reconcile tracing with
  `krateo.io/traceparent` continuation across the composition tree (#5,
  `v1.3.0`).
- **2026 — status projection engine**: jq-based `pkg/tools/statusprojection`
  (`Mapping`/`Project`), the wire format core-provider ships to
  composition-dynamic-controller ConfigMaps; hardened against non-JSON-safe
  sources and empty jq output.
- **2026 — incomplete-create recovery via observe (#2)**: replaced the
  historical "refuse forever until a human removes
  `krateo.io/external-create-pending`" behavior with reconciling the
  handshake annotations against observed reality (present → record success;
  absent → recreate; observe error → conservative refusal). Companion lesson
  shipped later in core-provider#67: `Observe` must be side-effect-free or
  this recovery wedges — see
  [overview](./overview.md#observe-must-be-side-effect-free).
- **2025 — OTel queue/reconcile metrics (#56)**, throttled warning event
  recorder (#54/#55), ResourceVersion-aware update classification so
  status-only writes no longer self-trigger reconciles (#52).
- **2025 — event queueing revision (KRA-761, #32)** and the priority queue +
  metrics server (KRA-631, #28): dedup'd events, Low/Normal/High priorities,
  rate-limited retries only.
- **2024 — origin (KRA-203, #16 and earlier)**: initial extraction of the
  dynamic-client managed reconciler — builder, pluralizer via plumbing,
  pause annotation, finalizer and external-create annotation handshake.
