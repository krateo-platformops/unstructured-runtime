package controller

import (
	"context"

	"github.com/krateo-platformops/plumbing/managementpolicy"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// VerbDeclarer is an OPTIONAL handler interface (#110, D8). DeclaredVerbs returns the handler's
// DECLARED verb set for obj, what its API supports, not its EFFECTIVE set: the runtime intersects it
// with the object's krateo.io/management-policy itself, so a handler never reads the annotation.
//
// The runtime type-asserts the handler once per pass, per object, and hands the result to plumbing's
// managementpolicy.For where it used to hand nil. Three answers are distinct and must stay so:
//
//   - the handler does not implement the interface, or returns a nil set with a nil error: "no verb
//     information". The policy alone decides, exactly as before the interface existed. A handler that
//     predates it therefore keeps reconciling.
//   - a non-nil EMPTY set (for example []managementpolicy.Verb{}): "declares nothing". Every write
//     verb is reported as not declared. Return this only when the API really supports no write.
//   - an ERROR: the handler cannot determine its verbs this pass. The runtime returns the error and
//     acts on nothing (no create, update, delete or finalizer release), so a handler that cannot tell
//     is never read as declaring none. Return an error, never an empty set, when in doubt.
//
// A verb absent from the set is withheld whatever the annotation says, and the runtime reports it by
// the verb:
//
//	create  absent resource: Ready=False/CreateNotDeclared (verdict failed), Synced=True, no create
//	update  drifted resource: Ready=True/UpdateNotDeclared, Synced=True, no update
//	delete  on deletion the external resource is KEPT (as for deletion-policy=orphan), a Warning event
//	        DeleteNotDeclared is recorded, and the finalizer is released
//
// The reason literals are plumbing managementpolicy's. They are distinct from CreateWithheldByPolicy
// and its siblings, because the owner differs: a declared verb is changed by the API's author, a
// policy by the object's annotation. When both apply, not-declared wins. Observe is always implied.
//
// DeclaredVerbs should be cheap and local (read from the handler's definition, not a network call):
// it runs on every pass, before the rate-limit gate.
type VerbDeclarer interface {
	DeclaredVerbs(ctx context.Context, obj *unstructured.Unstructured) ([]managementpolicy.Verb, error)
}

type declaredVerbsKey struct{}

// withDeclaredVerbs carries the verbs the handler declared for THIS pass's object to the nested
// handleObserve call, so the decision is made from one answer per pass (no second asker).
func withDeclaredVerbs(ctx context.Context, declared []managementpolicy.Verb) context.Context {
	return context.WithValue(ctx, declaredVerbsKey{}, declared)
}

// declaredVerbsFrom returns the pass's declared verbs; nil (no verb information) when none were
// recorded, which is every direct call outside processItem and every handler without VerbDeclarer.
func declaredVerbsFrom(ctx context.Context) []managementpolicy.Verb {
	declared, _ := ctx.Value(declaredVerbsKey{}).([]managementpolicy.Verb)
	return declared
}

// askDeclaredVerbs asks the handler, if it is a VerbDeclarer, for its declared verbs for el.
func (c *Controller) askDeclaredVerbs(ctx context.Context, el *unstructured.Unstructured) ([]managementpolicy.Verb, error) {
	vd, ok := c.externalClient.(VerbDeclarer)
	if !ok {
		return nil, nil
	}
	return vd.DeclaredVerbs(ctx, el)
}

// decisionFor is the pass's one management decision for el: the annotations intersected with the
// verbs the handler declared for this pass.
func decisionFor(ctx context.Context, el *unstructured.Unstructured) managementpolicy.Decision {
	return meta.ManagementDecisionFor(el, declaredVerbsFrom(ctx))
}

const (
	createNotDeclaredMessage = "the external API declares no create verb, so this resource cannot be created. " +
		"Only the API's author can change that, by declaring one; krateo.io/management-policy cannot"
	updateNotDeclaredMessage = "the external API declares no update verb, so drift between the spec and the external " +
		"resource is not corrected. Only the API's author can change that, by declaring one; krateo.io/management-policy cannot"
	deleteNotDeclaredMessage = "the external API declares no delete verb, so the external resource is kept (as for " +
		"deletion-policy=orphan) and the finalizer is released. Only the API's author can change that, by declaring one; " +
		"krateo.io/management-policy cannot"
)
