package controller

import "errors"

// ErrExistenceAbsenceUnconfirmable marks an existence-check error whose listing SUCCEEDED and matched
// nothing, where the API's absence is NOT authoritative, so the check can only ever answer YES (#153).
//
// # When a handler may return it
//
// ONLY for a synthesised no-match from a listing that succeeded, for a kind that does not declare its
// absence authoritative (rest-dynamic-controller: a findby listing without absenceIsAuthoritative). For
// such a kind "nothing matched" is not proof that the earlier create did not land, so the handler cannot
// answer absent (false, nil): that would dispatch a second create and risk a duplicate. It also cannot
// answer present. The error is therefore final until the resource shows up, and no amount of waiting
// turns it into an answer.
//
// # When it must NOT
//
// Not for a 5xx, a timeout or any transport failure, a 401/403, or an asynchronous operation still in
// flight. Those can answer on a later pass: leave them unmarked or ExistenceUndetermined, and they keep
// clearing by themselves at any marker age. A kind that DOES declare absence authoritative never returns
// this: it answers (false, nil).
//
// Nor is it ExistenceUnanswerable: that declares that NO request can ever be built, and on deletion
// releases the finalizer without calling the handler's Delete. This marker does not change deletion
// (an object being deleted keeps DeletionWaitsOnCreateOutcome), because here a request WAS made and the
// resource may exist.
//
// # What the runtime does with it
//
// While the create-pending marker is unanswered it reports Ready=False/CreateOutcomeUnresolved on the
// FIRST pass, with exactly the message, Warning event and log line the escalation produces after
// Options.CreateOutcomeUnresolvedAfter, instead of waiting that bound out behind
// CreateOutcomeUnknown's "clearing by itself" wording, which is false for this class. No reason or
// condition type is added: only the timing changes. The marker, the existence-check precedence, the
// create and recovery behaviour and the finalizer are unchanged, and no create is dispatched. If the
// check later answers YES, the state clears exactly as it does today.
//
// Recognition is by this sentinel (errors.Is) only, never by message text.
var ErrExistenceAbsenceUnconfirmable = errors.New("a successful lookup matched nothing, and the API's absence is not authoritative for this object")

// ExistenceAbsenceUnconfirmable wraps an existence-check error to declare it absence-unconfirmable (see
// ErrExistenceAbsenceUnconfirmable for exactly when). errors.Is(result, ErrExistenceAbsenceUnconfirmable)
// is true, and the handler's own error stays reachable with errors.Is and errors.As.
func ExistenceAbsenceUnconfirmable(err error) error {
	if err == nil {
		return nil
	}
	return existenceAbsenceUnconfirmableError{err}
}

// IsExistenceAbsenceUnconfirmable reports whether err (or anything it wraps) declares the existence
// check's no-match unconfirmable.
func IsExistenceAbsenceUnconfirmable(err error) bool {
	return errors.Is(err, ErrExistenceAbsenceUnconfirmable)
}

type existenceAbsenceUnconfirmableError struct{ error }

func (e existenceAbsenceUnconfirmableError) Unwrap() []error {
	return []error{ErrExistenceAbsenceUnconfirmable, e.error}
}

// Error keeps the handler's own message: the declaration must not change what the logs say the cause is.
func (e existenceAbsenceUnconfirmableError) Error() string { return e.error.Error() }
