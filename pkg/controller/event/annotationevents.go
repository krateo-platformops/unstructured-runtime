package event

type Action string

const (
	OnChange Action = "OnChange"
	OnDelete Action = "OnDelete"
	OnCreate Action = "OnCreate"
	OnAny    Action = "OnAny"
)

type AnnotationEvent struct {
	EventType  EventType `json:"eventType"`
	Annotation string    `json:"annotation"`
	OnAction   Action    `json:"onAction"`
}

// This is a list of annotation events.
// It is used to store events that are triggered by annotations in the resource.
// The list is used to determine which events to trigger based on the annotations present in the resource.
type AnnotationEvents []AnnotationEvent

func NewAnnotationEvents(evts ...AnnotationEvent) AnnotationEvents {
	return AnnotationEvents(evts)
}

func (ae AnnotationEvents) HasAnnotation(annotation string) bool {
	for _, event := range ae {
		if event.Annotation == annotation {
			return true
		}
	}
	return false
}

// Remove removes all events with the specified annotation
func (ae *AnnotationEvents) Remove(annotation string) {
	filtered := make(AnnotationEvents, 0, len(*ae))
	for _, event := range *ae {
		if event.Annotation != annotation {
			filtered = append(filtered, event)
		}
	}
	*ae = filtered
}

// Add adds an event with optional overwrite capability
func (ae *AnnotationEvents) Add(eventType EventType, annotation string, action Action, overwrite bool) {
	if overwrite {
		// Remove existing event with same annotation
		ae.Remove(annotation)
	} else if ae.HasAnnotation(annotation) {
		// Don't add if already exists and overwrite is false
		return
	}

	*ae = append(*ae, AnnotationEvent{
		EventType:  eventType,
		Annotation: annotation,
		OnAction:   action,
	})
}

// AddDistinct adds an event for annotation unless one with the same annotation AND the same action is
// already registered. Unlike Add, it lets one annotation carry several entries that differ in action
// (for example OnDelete -> Create beside OnAny -> Observe).
//
// ORDER MATTERS. The controller's UpdateFunc walks the list in order and returns on the FIRST entry that
// triggers, so for an update that satisfies two entries of one annotation only the earlier one queues
// anything. Register the narrower entry first: an OnDelete entry placed before an OnAny entry still wins
// on a delete, and the OnAny entry only sees the creates and changes the narrower one does not take.
func (ae *AnnotationEvents) AddDistinct(eventType EventType, annotation string, action Action) {
	for _, event := range *ae {
		if event.Annotation == annotation && event.OnAction == action {
			return
		}
	}
	*ae = append(*ae, AnnotationEvent{
		EventType:  eventType,
		Annotation: annotation,
		OnAction:   action,
	})
}
