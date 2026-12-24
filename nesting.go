package avro

import "fmt"

// maxErrorContexts is how many arrays, maps and records name themselves in an error, starting from the innermost,
// so an error stays small however deep its data nests.
const maxErrorContexts = 32

// openNested adds levels to depth unless err is set already or that exceeds maxDepth.
func openNested(depth *int, levels, maxDepth int, err *error, operation string) bool {
	switch {
	case *err != nil:
		return false
	case levels > maxDepth-*depth:
		*err = fmt.Errorf("avro: %s: %w", operation, ErrMaxDepth)
		return false
	}
	*depth += levels
	return true
}

// addContext names the array, map or record that was being coded when err happened.
func addContext(err error, context string) error {
	contexts := 1
	//nolint:errorlint // Only the outermost error is extended.
	if inner, ok := err.(*contextError); ok {
		contexts += inner.contexts
	}
	if contexts > maxErrorContexts {
		return err
	}
	return &contextError{context: context, contexts: contexts, err: err}
}

type contextError struct {
	context  string
	contexts int
	err      error
}

func (e *contextError) Error() string {
	return e.context + ": " + e.err.Error()
}

func (e *contextError) Unwrap() error {
	return e.err
}
