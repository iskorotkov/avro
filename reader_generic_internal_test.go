package avro

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestByteArrayType_LimitsLongTypes(t *testing.T) {
	defer func(count int64) { byteArrayTypeCount.Store(count) }(byteArrayTypeCount.Load())
	const known, unknown = smallByteArray + 1, smallByteArray + 2

	_, err := byteArrayType(known)
	require.NoError(t, err)
	byteArrayTypeCount.Store(maxByteArrayTypes)

	for _, size := range []int{0, smallByteArray, known} {
		typ, err := byteArrayType(size)
		require.NoError(t, err)
		assert.Equal(t, size, typ.Len())
	}
	_, err = byteArrayType(unknown)
	require.Error(t, err)
	assert.EqualValues(t, maxByteArrayTypes, byteArrayTypeCount.Load())
}
