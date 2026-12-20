package avro

import (
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
)

const (
	// maxBlockPrealloc caps how many items a block header may allocate before they are decoded,
	// unless its count was checked against the remaining input.
	maxBlockPrealloc = 4096

	// maxBlockPreallocBytes caps the memory a block header, or a fixed value on a stream, may allocate before its input is read.
	maxBlockPreallocBytes = 1 << 20

	// valuesPerInputByte is how many values that take no bytes each input byte of a value allows beyond
	// `Config.MaxValuesWithoutInput`, so data with nulls and defaults among its bytes decodes however large it is.
	valuesPerInputByte = 4
)

var (
	// ErrMaxDepth is reported when recursive values nest deeper than `Config.MaxDepth`.
	ErrMaxDepth = errors.New("nesting depth exceeds `Config.MaxDepth`")

	// ErrMaxSliceAllocSize is reported when a decoded value holds more array elements than `Config.MaxSliceAllocSize`.
	ErrMaxSliceAllocSize = errors.New("size is greater than `Config.MaxSliceAllocSize`")

	// ErrMaxMapAllocSize is reported when a decoded value holds more map entries than `Config.MaxMapAllocSize`.
	ErrMaxMapAllocSize = errors.New("size is greater than `Config.MaxMapAllocSize`")

	// ErrMaxByteSliceSize is reported when a bytes or string value is longer than `Config.MaxByteSliceSize`.
	ErrMaxByteSliceSize = errors.New("size is greater than `Config.MaxByteSliceSize`")

	// ErrMaxValuesWithoutInput is reported when a decoded value builds more values without reading input,
	// such as nulls, empty records and field defaults, than `Config.MaxValuesWithoutInput`.
	ErrMaxValuesWithoutInput = errors.New("values built without input exceed `Config.MaxValuesWithoutInput`")

	// errBlockCountExceedsInput is reported when an array or map block count cannot fit in the remaining input.
	errBlockCountExceedsInput = fmt.Errorf("block count exceeds remaining input: %w", io.ErrUnexpectedEOF)
)

// readerLimits tracks the resources consumed by the outermost value currently being decoded.
type readerLimits struct {
	open      int
	nest      nesting
	sliceElem int
	mapElem   int
	// start is the input offset where the value began.
	start int
	// withoutInput counts values built that take no bytes.
	withoutInput int
	// helper marks a reader that decodes a field default, whose values its decoder has already charged.
	helper bool
}

// lengther is implemented by in-memory readers that know how many bytes are left.
type lengther interface {
	Len() int
}

// beginValue starts a new per-value budget unless another value is already being decoded.
func (r *Reader) beginValue() {
	if r.limits.open == 0 {
		r.limits = readerLimits{start: r.offset()}
	}
	r.limits.open++
}

func (r *Reader) endValue() {
	r.limits.open--
}

// enterNested opens one more nesting level of a recursive record, as nesting.enter describes.
func (r *Reader) enterNested() bool {
	return r.limits.nest.enter(r.cfg.getMaxDepth(), &r.Error, "decode")
}

// leaveNested closes a nesting level, as nesting.leave describes.
func (r *Reader) leaveNested() {
	r.limits.nest.leave(&r.Error)
}

// remainingInput returns the number of unread input bytes, or -1 when it is unknown.
func (r *Reader) remainingInput() int {
	buffered := r.tail - r.head
	switch {
	case r.reader == nil:
		return buffered
	case r.sized != nil:
		return buffered + r.sized.Len()
	default:
		return -1
	}
}

// reportErr records err for operation unless an earlier error other than io.EOF is already recorded.
func (r *Reader) reportErr(operation string, err error) {
	if r.Error != nil && !errors.Is(r.Error, io.EOF) {
		return
	}
	r.Error = fmt.Errorf("avro: %s: %w", operation, err)
}

// reportTruncated records an error wrapping io.ErrUnexpectedEOF for a value that cannot fit in the remaining input.
func (r *Reader) reportTruncated(operation, msg string) {
	r.reportErr(operation, fmt.Errorf("%s: %w", msg, io.ErrUnexpectedEOF))
}

// allowArrayBlock reports whether an array block of n items of the given shape may be decoded.
func (r *Reader) allowArrayBlock(n int, item itemShape) bool {
	const op = "decode array"
	return r.charge(&r.limits.sliceElem, n, r.cfg.getMaxSliceAllocSize(), op, ErrMaxSliceAllocSize) &&
		r.allowBlock(op, n, item.minWireSize)
}

// allowMapBlock reports whether a map block of n entries whose values have the given shape may be decoded.
func (r *Reader) allowMapBlock(n int, value itemShape) bool {
	const op = "decode map"
	return r.charge(&r.limits.mapElem, n, r.cfg.getMaxMapAllocSize(), op, ErrMaxMapAllocSize) &&
		r.allowBlock(op, n, mapEntryWireSize(value))
}

// mapEntryWireSize returns a lower bound on the input bytes one map entry takes: its key and its value.
func mapEntryWireSize(value itemShape) int {
	return saturatingAdd(1, value.minWireSize)
}

// allowBlock checks the input n items of at least minWireSize bytes take against the remaining input.
func (r *Reader) allowBlock(op string, n, minWireSize int) bool {
	if rem := r.remainingInput(); minWireSize > 0 && rem >= 0 && exceeds(n, minWireSize, rem) {
		r.reportErr(op, errBlockCountExceedsInput)
		return false
	}
	return true
}

// startItem charges the values an item builds that take no bytes to the value being decoded, as the item starts.
// Their total may exceed `Config.MaxValuesWithoutInput` by valuesPerInputByte for each byte the value has read,
// so input that takes few or no bytes cannot build unbounded data.
func (r *Reader) startItem(op string, values int) bool {
	if values == 0 || r.limits.helper {
		return true
	}
	used := addSaturating(uint64(values), uint64(r.limits.withoutInput))
	allowed := addSaturating(uint64(r.cfg.getMaxValuesWithoutInput()), mulSaturating(r.offset()-r.limits.start, valuesPerInputByte))
	if used > allowed || used > math.MaxInt {
		r.reportErr(op, ErrMaxValuesWithoutInput)
		return false
	}
	r.limits.withoutInput = int(used)
	return true
}

// addSaturating returns a plus b, or the largest uint64 when that overflows.
func addSaturating(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

// mulSaturating returns a times b, or the largest uint64 when that overflows.
func mulSaturating(a, b int) uint64 {
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	if hi != 0 {
		return math.MaxUint64
	}
	return lo
}

// shareLimits runs fn with the helper reader rr counting its elements toward the limits of the value r is decoding,
// so the elements of a field default count like any other. The values it builds that take no bytes are charged
// by the default's decoder before it runs, so rr charges none.
func (r *Reader) shareLimits(rr *Reader, fn func()) {
	saved := r.limits
	rr.limits = r.limits
	rr.limits.helper = true
	defer func() {
		saved.sliceElem, saved.mapElem = rr.limits.sliceElem, rr.limits.mapElem
		r.limits = saved
		rr.limits = readerLimits{}
	}()
	fn()
}

// offset returns the number of input bytes read.
func (r *Reader) offset() int {
	return r.loaded + r.head
}

// allocItems returns how many of the left items of an allowed block to allocate in one step. A count checked against
// the remaining input is backed by it, as the same input filled with the smallest valid items would be, so all of them
// are allocated at once. Any other count grows by at most chunk items as they are decoded.
func (r *Reader) allocItems(left, chunk, minWireSize int) int {
	if minWireSize > 0 && r.remainingInput() >= 0 {
		return left
	}
	return min(left, chunk)
}

// preallocItems returns how many items of elemSize bytes a block may allocate before they are decoded.
func preallocItems(elemSize uintptr) int {
	if elemSize == 0 {
		return maxBlockPrealloc
	}
	return int(max(1, min(maxBlockPrealloc, maxBlockPreallocBytes/elemSize)))
}

// exceeds reports whether n items of size bytes need more than rem bytes, without overflowing.
func exceeds(n, size, rem int) bool {
	hi, lo := bits.Mul64(uint64(n), uint64(size))
	return hi != 0 || lo > uint64(rem)
}

func (r *Reader) charge(used *int, n, limit int, op string, err error) bool {
	if n > limit-*used {
		r.reportErr(op, err)
		return false
	}
	*used += n
	return true
}
