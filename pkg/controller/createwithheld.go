package controller

import (
	"fmt"

	"github.com/krateo-platformops/plumbing/managementpolicy"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// createWithheldMessage names the policy value that withholds create and how to allow it (#110, D4).
func createWithheldMessage(el *unstructured.Unstructured) string {
	value := el.GetAnnotations()[meta.AnnotationKeyManagementPolicy]
	return fmt.Sprintf("the external resource does not exist, and %s is %q, which does not allow create, so nothing creates it. "+
		"To allow create, set %s to %q (or to a verb set that includes create, e.g. %q), or remove the annotation",
		managementpolicy.AnnotationKey, value, managementpolicy.AnnotationKey,
		meta.ManagementPolicyDefault, "observe,create")
}

// createWithheldReady is the Ready condition a pass writes when create is withheld by
// krateo.io/management-policy and the resource is absent (#110, D4): Ready=False/CreateWithheldByPolicy,
// the report provider-runtime and the cdc give, so an object of this runtime is not the only one that
// says nothing.
//
// PRECEDENCE. The handler's conditions are applied to the object BEFORE this one, and a later write of
// the same type replaces an earlier one. A handler that already returned Ready=False with this very
// reason keeps its own, usually more specific, message: the runtime does not rewrite it. Any other
// Ready the handler returned for an absent resource whose create is withheld is replaced, since the
// runtime computed both facts itself and the two writers must not disagree on status or reason.
func createWithheldReady(el *unstructured.Unstructured, handler []metav1.Condition) (metav1.Condition, bool) {
	for _, c := range handler {
		if c.Type == condition.TypeReady && c.Status == metav1.ConditionFalse && c.Reason == managementpolicy.ReasonCreateWithheld {
			return c, false
		}
	}
	return condition.CreateWithheld(createWithheldMessage(el)), true
}
