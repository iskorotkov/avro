package avro

import "fmt"

// nesting counts how deeply values of recursive records nest inside one value. Reader and Writer share it,
// so decoding and encoding apply `Config.MaxDepth` and report deep errors the same way.
type nesting struct {
	depth int
	// innermostErr is the error as the innermost nesting level reported it.
	innermostErr error
}

// enter opens levels more levels. It refuses once *err is set, so no work continues below a failure,
// and when more than maxDepth levels would be open, which it records in *err.
func (n *nesting) enter(levels, maxDepth int, err *error, operation string) bool {
	switch {
	case *err != nil:
		return false
	case levels > maxDepth-n.depth:
		*err = fmt.Errorf("avro: %s: %w", operation, ErrMaxDepth)
		return false
	}
	n.depth += levels
	return true
}

// leave closes levels and keeps *err as the innermost level reported it. The codecs between two levels would
// otherwise wrap an error from deep inside once per level, so its message would grow with the square of the depth.
// The outermost level forgets the error, so the next value starts clean.
func (n *nesting) leave(levels int, err *error) {
	n.depth -= levels
	if *err != nil {
		if n.innermostErr == nil {
			n.innermostErr = *err
		}
		*err = n.innermostErr
	}
	if n.depth == 0 {
		n.innermostErr = nil
	}
}
