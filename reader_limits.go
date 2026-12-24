package avro

import (
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"slices"
	"unsafe"

	"github.com/modern-go/reflect2"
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

	// valuesPerFileItem is how many values without input each value of a container file builds free of its budget,
	// so a file may have any number of rows with columns of nulls.
	valuesPerFileItem = 512
	// memoryPerFileItem is how many of those may count memory of Go values.
	memoryPerFileItem = 32

	// valuesPerEmptyItem is how many values each value of an array item that takes no bytes counts as, since a count
	// of a few bytes repeats it.
	valuesPerEmptyItem = 16

	// bytesPerEmptyItemValue is how much memory of an array item that takes no bytes counts as one value.
	bytesPerEmptyItemValue = 16

	// bytesPerMemoryValue is how much memory of the Go values that decoding allocates counts as one value without input.
	bytesPerMemoryValue = 512

	// maxRecursiveFields is how many fields of a record that can contain itself are allocated before they are decoded,
	// since the first of them may hold the record again.
	maxRecursiveFields = 8

	// maxErrorContexts is how many arrays, maps and records name themselves in an error, starting from the innermost.
	maxErrorContexts = 32
)

var (
	// ErrMaxDepth is reported when recursive values nest deeper than `Config.MaxDepth`.
	ErrMaxDepth = errors.New("nesting depth exceeds `Config.MaxDepth`")

	// ErrMaxSliceAllocSize is reported when an array holds more items than `Config.MaxSliceAllocSize`.
	ErrMaxSliceAllocSize = errors.New("size is greater than `Config.MaxSliceAllocSize`")

	// ErrMaxMapAllocSize is reported when a map holds more entries than `Config.MaxMapAllocSize`.
	ErrMaxMapAllocSize = errors.New("size is greater than `Config.MaxMapAllocSize`")

	// ErrMaxTotalItems is reported when all arrays and maps of a decoded value together hold more items than
	// `Config.MaxTotalItems`.
	ErrMaxTotalItems = errors.New("arrays and maps hold more items than `Config.MaxTotalItems`")

	// ErrMaxByteSliceSize is reported when a bytes or string value is longer than `Config.MaxByteSliceSize`.
	ErrMaxByteSliceSize = errors.New("size is greater than `Config.MaxByteSliceSize`")

	// ErrMaxValuesWithoutInput is reported when a decoded value builds more values without reading input,
	// such as nulls, empty records and field defaults, than `Config.MaxValuesWithoutInput`.
	ErrMaxValuesWithoutInput = errors.New("values built without input exceed `Config.MaxValuesWithoutInput`")

	// errBlockCountExceedsInput is reported when an array or map block count cannot fit in the remaining input.
	errBlockCountExceedsInput = fmt.Errorf("block count exceeds remaining input: %w", io.ErrUnexpectedEOF)
)

// isLimitError reports whether err is that of a limit of `Config`.
func isLimitError(err error) bool {
	return slices.ContainsFunc([]error{ErrMaxDepth, ErrMaxSliceAllocSize, ErrMaxMapAllocSize, ErrMaxTotalItems, ErrMaxByteSliceSize, ErrMaxValuesWithoutInput},
		func(limit error) bool { return errors.Is(err, limit) })
}

// readerLimits tracks the resources consumed by the outermost value currently being decoded.
type readerLimits struct {
	open int
	nest nesting
	// items counts the array items and map entries of the value.
	items int
	// start is the input offset where the budget of values without input began.
	start int
	// withoutInput counts values built that take no bytes.
	withoutInput int
	// repeated counts those of them that items taking no bytes built, which a count of a few bytes repeats.
	repeated int
	// memory counts those of them that stand for memory.
	memory int
	// memoryRest is how many bytes of memory do not count as a value yet.
	memoryRest int
	// owed is the least input the items still to be decoded in the open blocks take. It is tracked only when the input
	// length is known, so nested blocks cannot each claim the same bytes.
	owed int
	// errorContexts counts the arrays, maps and records named in the current error, and innermostContexts those named
	// when the innermost nesting level reported it.
	errorContexts     int
	innermostContexts int
	// helper marks a reader that decodes a field default, whose values its decoder has already charged.
	helper bool
}

// lengther is implemented by in-memory readers that know how many bytes are left.
type lengther interface {
	Len() int
}

// inMemoryReader is implemented by the in-memory readers of this module's other packages.
// The root package cannot name their types: importing its own module breaks go.mod replace.
type inMemoryReader interface {
	lengther
	InMemory()
}

// beginValue starts a new per-value budget unless another value is already being decoded. It carries over the values
// without input that must not add up over many values, as far as the bytes the last value read do not allow for them:
// all of them when it read none, those that a count repeated, and, for a container file, whose schema comes from the
// same source as its data, those beyond valuesPerFileItem.
func (r *Reader) beginValue() {
	if r.limits.open == 0 {
		start := r.offset()
		carried := r.limits.withoutInput
		if read := min(start-r.limits.start, math.MaxInt/valuesPerInputByte); read > 0 {
			if r.ownDecoders != nil {
				carried -= min(valuesPerFileItem, carried-r.limits.memory)
			} else {
				carried = r.limits.repeated
			}
			carried = max(0, carried-read*valuesPerInputByte)
		}
		r.limits = readerLimits{start: start, withoutInput: carried, repeated: carried, memory: carried - memoryPerFileItem}
	}
	r.limits.open++
}

func (r *Reader) endValue() {
	r.limits.open--
}

// enterNested opens the nesting levels of a recursive record, as nesting.enter describes.
func (r *Reader) enterNested(levels int) bool {
	return r.limits.nest.enter(levels, r.cfg.getMaxDepth(), &r.Error, "decode")
}

// leaveNested closes nesting levels, as nesting.leave describes.
func (r *Reader) leaveNested(levels int) {
	innermost := r.limits.nest.innermostErr == nil
	r.limits.nest.leave(levels, &r.Error)
	switch {
	case r.Error == nil:
	case innermost:
		r.limits.innermostContexts = r.limits.errorContexts
	default:
		r.limits.errorContexts = r.limits.innermostContexts
	}
}

// addErrorContext names context, an array, map or record that was being decoded, in the current error. Outer ones are
// left out once maxErrorContexts are named, so an error stays small however deep its schema nests.
func (r *Reader) addErrorContext(context string) {
	if r.limits.errorContexts >= maxErrorContexts {
		return
	}
	r.limits.errorContexts++
	r.Error = fmt.Errorf("%s: %w", context, r.Error)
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

// allowArrayBlock reports whether an array block of n items of the given shape may be decoded into a slice that holds
// size items already.
func (r *Reader) allowArrayBlock(n, size int, item itemShape) bool {
	const op = "decode array"
	return r.allowLength(op, n, size, r.cfg.getMaxSliceAllocSize(), ErrMaxSliceAllocSize) && r.allowItems(op, n, item.minWireSize)
}

// allowMapBlock reports whether a map block of n entries whose values have the given shape may be decoded into a map
// after size other entries.
func (r *Reader) allowMapBlock(n, size int, value itemShape) bool {
	const op = "decode map"
	return r.allowLength(op, n, size, r.cfg.getMaxMapAllocSize(), ErrMaxMapAllocSize) && r.allowItems(op, n, mapEntryWireSize(value))
}

// allowLength checks n more items of one array or map against the limit of its length. A field default is as long as
// its schema says, so that limit is not for it.
func (r *Reader) allowLength(op string, n, size, limit int, err error) bool {
	if n > limit-size && !r.limits.helper {
		r.reportErr(op, err)
		return false
	}
	return true
}

// allowItems charges the n items of a block to the value being decoded, and checks the input they take, at least
// minWireSize bytes each, against the remaining input.
func (r *Reader) allowItems(op string, n, minWireSize int) bool {
	if n > r.cfg.getMaxTotalItems()-r.limits.items {
		r.reportErr(op, ErrMaxTotalItems)
		return false
	}
	r.limits.items += n
	return r.allowBlock(op, n, minWireSize)
}

// mapEntryWireSize returns a lower bound on the input bytes one map entry takes: its key and its value.
func mapEntryWireSize(value itemShape) int {
	return saturatingAdd(1, value.minWireSize)
}

// allowBlock checks the input n items of at least minWireSize bytes take against the remaining input.
func (r *Reader) allowBlock(op string, n, minWireSize int) bool {
	if rem := r.remainingInput(); minWireSize > 0 && rem >= 0 && exceeds(n, minWireSize, max(0, rem-r.limits.owed)) {
		r.reportErr(op, errBlockCountExceedsInput)
		return false
	}
	return true
}

// newValue allocates a Go value of typ to decode into, or returns nil when its memory exceeds the limits.
func (r *Reader) newValue(typ reflect2.Type) unsafe.Pointer {
	if !r.chargeMemory(int(typ.Type1().Size())) {
		return nil
	}
	return typ.UnsafeNew()
}

// chargeMemory counts size bytes of memory that decoding takes toward the values without input, wherever they are
// allocated, so that input of few bytes cannot fill large Go types without end.
func (r *Reader) chargeMemory(size int) bool {
	size = saturatingAdd(size, r.limits.memoryRest)
	if size < bytesPerMemoryValue {
		r.limits.memoryRest = size
		return true
	}
	r.limits.memoryRest = size % bytesPerMemoryValue
	values := size / bytesPerMemoryValue
	if !r.chargeValues("allocate value", values) {
		return false
	}
	r.limits.memory += values
	return true
}

// owe reserves the input an allowed block of n items takes, at least minWireSize bytes each, and returns how much of it
// each item gives back as it starts.
func (r *Reader) owe(n, minWireSize int) int {
	if minWireSize == 0 || r.remainingInput() < 0 {
		return 0
	}
	r.limits.owed += n * minWireSize
	return minWireSize
}

// startItem charges the values an item builds that take no bytes to the value being decoded, as the item starts.
// Their total may exceed `Config.MaxValuesWithoutInput` by valuesPerInputByte for each byte of the value,
// so input that takes few or no bytes cannot build unbounded data.
func (r *Reader) startItem(op string, values int) bool {
	return values == 0 || r.limits.helper || r.chargeValues(op, values)
}

func (r *Reader) chargeValues(op string, values int) bool {
	// The bytes read matter only beyond the limit itself.
	limit := r.cfg.getMaxValuesWithoutInput()
	if (values > limit || r.limits.withoutInput > limit-values) && values > r.valuesLeft() {
		r.reportErr(op, ErrMaxValuesWithoutInput)
		return false
	}
	r.limits.withoutInput += values
	return true
}

// valuesLeft returns how many more values without input the value being decoded may build, given the bytes it has read
// and those its open blocks still hold.
func (r *Reader) valuesLeft() int {
	paid := saturatingMul(r.offset()-r.limits.start+r.limits.owed, valuesPerInputByte)
	return max(0, saturatingAdd(r.cfg.getMaxValuesWithoutInput(), paid)-r.limits.withoutInput)
}

// startBlockItem charges the values an item of an array or map builds that take no bytes, as startItem does, and the
// memory it takes.
func (r *Reader) startBlockItem(op string, item itemShape) bool {
	if !r.startItem(op, item.valuesWithoutInput) || !r.chargeMemory(item.memory) {
		return false
	}
	if item.minWireSize == 0 {
		r.limits.repeated = saturatingAdd(r.limits.repeated, item.valuesWithoutInput)
	}
	return true
}

// shareLimits runs fn with the helper reader rr counting its elements toward the limits of the value r is decoding,
// so the elements and the memory of a field default count like any other. The values it builds that take no bytes are
// charged by the default's decoder before it runs, so rr charges none.
func (r *Reader) shareLimits(rr *Reader, fn func()) {
	saved := r.limits
	rr.limits = r.limits
	rr.limits.helper = true
	rr.limits.owed = 0
	rr.limits.start = rr.offset() - (r.offset() - r.limits.start + r.limits.owed)
	defer func() {
		saved.withoutInput, saved.memory, saved.memoryRest = rr.limits.withoutInput, rr.limits.memory, rr.limits.memoryRest
		saved.items = rr.limits.items
		r.limits = saved
		rr.limits = readerLimits{}
	}()
	fn()
}

// offset returns the number of input bytes read.
func (r *Reader) offset() int {
	return r.loaded + r.head
}

// allocItems returns how many of the left items of an allowed block to allocate in one step: all of them when the
// input they take at least backs their memory and their count was checked against it. Any other count grows by at most
// chunk items as they are decoded, and by fewer the deeper the block nests, so blocks that hold one another cannot
// each allocate a whole chunk.
func (r *Reader) allocItems(left, chunk int, backed bool) int {
	if backed && r.remainingInput() >= 0 {
		return left
	}
	return min(left, max(1, chunk/(r.limits.nest.depth+1)))
}

// preallocItems returns how many items of elemSize bytes a block may allocate before they are decoded.
func preallocItems(elemSize uintptr) int {
	if elemSize == 0 {
		return maxBlockPrealloc
	}
	return int(max(1, min(maxBlockPrealloc, maxBlockPreallocBytes/elemSize)))
}

// preallocFields returns how many of the n fields of a record that counts levels to allocate before they are decoded.
func preallocFields(n, levels int) int {
	if levels > 0 {
		return min(n, maxRecursiveFields)
	}
	return n
}

// exceeds reports whether n items of size bytes need more than rem bytes, without overflowing.
func exceeds(n, size, rem int) bool {
	hi, lo := bits.Mul64(uint64(n), uint64(size))
	return hi != 0 || lo > uint64(rem)
}
