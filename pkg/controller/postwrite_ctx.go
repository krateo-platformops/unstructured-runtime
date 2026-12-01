package controller

import "context"

type postWriteObserveKey struct{}

// IsPostWriteObserve reports whether ctx belongs to the post-write confirmation Observe (#155): the
// single Observe the runtime queues after a SUCCESSFUL Create or Update, to see whether the vendor
// has converged.
//
// It is true only for that pass. Every other Observe (a watch event, a resync, a scheduled recheck)
// and every other hook sees false.
//
// The runtime dispatches nothing from the confirmation pass: whatever the handler returns, no
// Create or Update follows from it. That is what makes it safe for a handler to treat it
// differently in ONE respect: skip per-pass bookkeeping (counters, latches, budgets) that would
// otherwise charge one write twice, once for the write's pass and once for its confirmation.
//
// It does NOT change what the handler should return. Report the observation as usual.
func IsPostWriteObserve(ctx context.Context) bool {
	v, _ := ctx.Value(postWriteObserveKey{}).(bool)
	return v
}

// WithPostWriteObserve returns ctx marked as the post-write confirmation Observe, as the runtime
// does. It exists for handler tests; the runtime sets it itself.
func WithPostWriteObserve(ctx context.Context) context.Context {
	return context.WithValue(ctx, postWriteObserveKey{}, true)
}
