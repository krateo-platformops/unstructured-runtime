package controller

import (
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

func markerKey(o *unstructured.Unstructured, key string) string {
	return o.GetNamespace() + "/" + o.GetName() + "/" + key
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
