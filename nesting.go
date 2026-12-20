package avro

import "fmt"

// nesting counts how deeply values of recursive records nest inside one value. Reader and Writer share it,
// so decoding and encoding apply `Config.MaxDepth` and report deep errors the same way.
type nesting struct {
	depth int
	// innermostErr is the error as the innermost nesting level reported it.
	innermostErr error
}

// enter opens one more level. It refuses once *err is set, so no work continues below a failure,
// and once maxDepth levels are open, which it records in *err.
func (n *nesting) enter(maxDepth int, err *error, operation string) bool {
	switch {
	case *err != nil:
		return false
	case n.depth >= maxDepth:
		*err = fmt.Errorf("avro: %s: %w", operation, ErrMaxDepth)
		return false
	}
	n.depth++
	return true
}

// leave closes a level and keeps *err as the innermost level reported it. The codecs between two levels would
// otherwise wrap an error from deep inside once per level, so its message would grow with the square of the depth.
// The outermost level forgets the error, so the next value starts clean.
func (n *nesting) leave(err *error) {
	n.depth--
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
