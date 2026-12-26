package controller

import (
	"fmt"
	"testing"
	"time"

	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/objectref"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/priorityqueue"
	"github.com/stretchr/testify/require"
)

// With many objects the periodic looks fill the queue. The look after a write comes before them, a handler's
// recheck after them, and a person's next change before both.
func TestTheLookAfterAWriteComesBeforeThePeriodicOnes(t *testing.T) {
	ctrl, observe, _ := gateController(t, nil, &absentClient{})
	t.Cleanup(ctrl.queue.ShutDown)
	ref := func(name string) objectref.ObjectRef {
		r := observe.ObjectRef
		r.Name = name
		return r
	}
	add := func(name string, priority int) {
		ctrl.queue.AddWithOpts(priorityqueue.AddOpts{Priority: priority}, ctrlevent.Event{EventType: ctrlevent.Observe, ObjectRef: ref(name)})
	}
	const periodic = 20
	for i := range periodic {
		add(fmt.Sprintf("periodic-%02d", i), LowPriority)
	}
	ctrl.scheduleRecheck(ref("recheck"), MinRecheckAfter)
	ctrl.schedulePostWriteObserve(ref("written"), MinRecheckAfter)
	add("changed", HighPriority)
	require.Eventually(t, func() bool { return ctrl.queue.Len() == periodic+3 }, 10*time.Second, 10*time.Millisecond, "the delays pass")

	var got []string
	for range periodic + 3 {
		ev, _, _ := ctrl.queue.GetWithPriority()
		got = append(got, ev.(ctrlevent.Event).ObjectRef.Name)
		ctrl.queue.Done(ev)
	}
	require.Equal(t, []string{"changed", "written", "periodic-00"}, got[:3])
	require.Equal(t, "recheck", got[len(got)-1])
}
