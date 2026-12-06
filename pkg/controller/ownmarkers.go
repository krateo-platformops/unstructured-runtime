package controller

import (
	"strings"
	"sync"

	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// ownMarkerKeys are the judged annotations the runtime itself writes (the create handshake).
var ownMarkerKeys = []string{
	meta.AnnotationKeyExternalCreatePending,
	meta.AnnotationKeyExternalCreateSucceeded,
	meta.AnnotationKeyExternalCreateFailed,
}

func isOwnMarkerKey(key string) bool {
	for _, k := range ownMarkerKeys {
		if k == key {
			return true
		}
	}
	return false
}

// ownObjectID identifies the object an entry belongs to: its UID, so an object recreated under the same
// name does not inherit the old one's record, falling back to namespace/name where an object carries no
// UID (the fake clients of tests).
func ownObjectID(o *unstructured.Unstructured) string {
	if uid := string(o.GetUID()); uid != "" {
		return "uid:" + uid
	}
	return "name:" + o.GetNamespace() + "/" + o.GetName()
}

func markerKey(o *unstructured.Unstructured, key string) string {
	return ownObjectID(o) + "|" + key
}

// forgetOwnMarkers drops every record of o. The informer's DeleteFunc calls it (tombstones included), so
// a long-running controller with object churn keeps no entry for an object that is gone.
func forgetOwnMarkers(m *sync.Map, o *unstructured.Unstructured) {
	prefix := ownObjectID(o) + "|"
	m.Range(func(k, _ any) bool {
		if s, ok := k.(string); ok && strings.HasPrefix(s, prefix) {
			m.Delete(k)
		}
		return true
	})
}

// forgetOwnMarker drops the record of one marker the runtime itself removes.
func (c *Controller) forgetOwnMarker(o *unstructured.Unstructured, key string) {
	if c.ownMarkers != nil {
		c.ownMarkers.Delete(markerKey(o, key))
	}
}

// noteOwnMarker records the value of the external-create-* marker `key` currently on el, which the
// caller has just set and is about to write. It must run BEFORE the write: the informer can deliver the
// update before the write call returns, and the UpdateFunc compares the new value with what was recorded
// here to tell the runtime's own write from a person's edit (recognised by what the runtime recorded,
// not by timing).
func (c *Controller) noteOwnMarker(el *unstructured.Unstructured, key string) {
	if c.ownMarkers == nil {
		return
	}
	if v, ok := el.GetAnnotations()[key]; ok {
		c.ownMarkers.Store(markerKey(el, key), v)
	}
}
