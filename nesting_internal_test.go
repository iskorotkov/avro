package avro

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNesting_Enter(t *testing.T) {
	errEarlier := errors.New("earlier")

	tests := []struct {
		name    string
		depth   int
		err     error
		want    bool
		wantErr error
	}{
		{name: "below the limit", depth: 1, want: true},
		{name: "at the limit", depth: 2, wantErr: ErrMaxDepth},
		{name: "after an error", depth: 0, err: errEarlier, wantErr: errEarlier},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			n := nesting{depth: test.depth}
			err := test.err

			got := n.enter(2, &err, "decode")

			assert.Equal(t, test.want, got)
			if test.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, test.wantErr)
		})
	}
}

func TestNesting_LeaveKeepsTheInnermostErrorForOneValue(t *testing.T) {
	errInner := errors.New("inner")
	var n nesting
	var err error
	for range 3 {
		require.True(t, n.enter(10, &err, "decode"))
	}

	err = errInner
	n.leave(&err)
	err = errors.Join(errors.New("middle"), err)
	n.leave(&err)
	err = errors.Join(errors.New("outer"), err)
	n.leave(&err)

	assert.Same(t, errInner, err)
	err = nil
	require.True(t, n.enter(10, &err, "decode"))
	err = errors.New("next value")
	n.leave(&err)
	assert.EqualError(t, err, "next value")
}
