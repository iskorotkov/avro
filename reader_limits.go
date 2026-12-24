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
	// maxBlockPrealloc and maxBlockPreallocBytes cap what a block header may allocate before its items are read.
	maxBlockPrealloc = 4096

	maxBlockPreallocBytes = 1 << 20

	// valuesPerInputByte is how many values without input each input byte allows beyond `Config.MaxValuesWithoutInput`.
	valuesPerInputByte = 4

	// valuesPerFileItem is how many values without input each value of a container file builds free of its budget.
	valuesPerFileItem = 512
	// memoryPerFileItem is how many of those may count memory.
	memoryPerFileItem = 32

	// valuesPerEmptyItem is how many times an array item that takes no bytes counts, since a count of a few bytes repeats it.
	valuesPerEmptyItem = 16

	// bytesPerEmptyItemValue is how much memory of such an item counts as one value.
	bytesPerEmptyItemValue = 16

	// bytesPerMemoryValue is how much allocated memory counts as one value without input.
	bytesPerMemoryValue = 512

	// maxRecursiveFields is how many fields of a recursive record are allocated before they are decoded.
	maxRecursiveFields = 8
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

	errBlockCountExceedsInput = fmt.Errorf("block count exceeds remaining input: %w", io.ErrUnexpectedEOF)
)

func isLimitError(err error) bool {
	return slices.ContainsFunc([]error{ErrMaxDepth, ErrMaxSliceAllocSize, ErrMaxMapAllocSize, ErrMaxTotalItems, ErrMaxByteSliceSize, ErrMaxValuesWithoutInput},
		func(limit error) bool { return errors.Is(err, limit) })
}

// readerLimits tracks what the outermost value being decoded has used. Values without input are those that take no bytes,
// and the memory that decoding allocates.
type readerLimits struct {
	open         int
	depth        int
	items        int
	start        int
	withoutInput int
	// repeated counts the values without input of items that take no bytes.
	repeated int
	// memory counts the values without input that stand for memory, and memoryRest the bytes that make up no value yet.
	memory     int
	memoryRest int
	// owed is the least input the items still to come in the open blocks take, when the input length is known.
	owed int
	// helper marks a reader that decodes a field default, whose values are charged already.
	helper bool
}

// lengther is an in-memory reader that knows how many bytes are left.
type lengther interface {
	Len() int
}

// inMemoryReader is implemented by the in-memory readers of this module's other packages, which this one cannot import.
type inMemoryReader interface {
	lengther
	InMemory()
}

// beginValue starts a new budget unless another value is being decoded. So that small values cannot add up without end, it
// carries over the values without input that the bytes of the last value do not allow for: all when it read none, else those
// repeated or, in a container file, those beyond valuesPerFileItem.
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

func (r *Reader) enterNested(levels int) bool {
	return openNested(&r.limits.depth, levels, r.cfg.getMaxDepth(), &r.Error, "decode")
}

func (r *Reader) leaveNested(levels int) {
	r.limits.depth -= levels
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

func (r *Reader) reportErr(operation string, err error) {
	if r.Error != nil && !errors.Is(r.Error, io.EOF) {
		return
	}
	r.Error = fmt.Errorf("avro: %s: %w", operation, err)
}

// reportTruncated reports a value that cannot fit in the remaining input.
func (r *Reader) reportTruncated(operation, msg string) {
	r.reportErr(operation, fmt.Errorf("%s: %w", msg, io.ErrUnexpectedEOF))
}

// allowArrayBlock checks and charges a block of n items of an array that has size items already.
func (r *Reader) allowArrayBlock(n, size int, item itemShape) bool {
	const op = "decode array"
	return r.allowLength(op, n, size, r.cfg.getMaxSliceAllocSize(), ErrMaxSliceAllocSize) && r.allowItems(op, n, item.minWireSize)
}

// allowMapBlock checks and charges a block of n entries of a map that has read size entries already.
func (r *Reader) allowMapBlock(n, size int, entry itemShape) bool {
	const op = "decode map"
	return r.allowLength(op, n, size, r.cfg.getMaxMapAllocSize(), ErrMaxMapAllocSize) && r.allowItems(op, n, entry.minWireSize)
}

// allowLength checks the length of one array or map. That of a field default is up to the schema.
func (r *Reader) allowLength(op string, n, size, limit int, err error) bool {
	if n > limit-size && !r.limits.helper {
		r.reportErr(op, err)
		return false
	}
	return true
}

// allowItems charges a block of n items to the value being decoded and checks the input they take.
func (r *Reader) allowItems(op string, n, minWireSize int) bool {
	if n > r.cfg.getMaxTotalItems()-r.limits.items {
		r.reportErr(op, ErrMaxTotalItems)
		return false
	}
	r.limits.items += n
	return r.allowBlock(op, n, minWireSize)
}

// allowBlock checks the input n items take against what remains.
func (r *Reader) allowBlock(op string, n, minWireSize int) bool {
	if rem := r.remainingInput(); minWireSize > 0 && rem >= 0 && exceeds(n, minWireSize, max(0, rem-r.limits.owed)) {
		r.reportErr(op, errBlockCountExceedsInput)
		return false
	}
	return true
}

func (r *Reader) newValue(typ reflect2.Type) unsafe.Pointer {
	if !r.chargeMemory(int(typ.Type1().Size())) {
		return nil
	}
	return typ.UnsafeNew()
}

// chargeMemory counts allocated memory toward the values without input.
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

// owe reserves the input an allowed block takes, and returns how much of it each item gives back as it starts.
func (r *Reader) owe(n, minWireSize int) int {
	if minWireSize == 0 || r.remainingInput() < 0 {
		return 0
	}
	r.limits.owed += n * minWireSize
	return minWireSize
}

// startItem charges the values without input an item builds.
func (r *Reader) startItem(op string, values int) bool {
	return values == 0 || r.limits.helper || r.chargeValues(op, values)
}

func (r *Reader) chargeValues(op string, values int) bool {
	limit := r.cfg.getMaxValuesWithoutInput()
	if (values > limit || r.limits.withoutInput > limit-values) && values > r.valuesLeft() {
		r.reportErr(op, ErrMaxValuesWithoutInput)
		return false
	}
	r.limits.withoutInput += values
	return true
}

// valuesLeft returns how many more values without input the bytes read and owed allow for.
func (r *Reader) valuesLeft() int {
	paid := saturatingMul(r.offset()-r.limits.start+r.limits.owed, valuesPerInputByte)
	return max(0, saturatingAdd(r.cfg.getMaxValuesWithoutInput(), paid)-r.limits.withoutInput)
}

func (r *Reader) startBlockItem(op string, item itemShape) bool {
	if !r.startItem(op, item.valuesWithoutInput) || !r.chargeMemory(item.memory) {
		return false
	}
	if item.minWireSize == 0 {
		r.limits.repeated = saturatingAdd(r.limits.repeated, item.valuesWithoutInput)
	}
	return true
}

// shareLimits runs fn with rr, which decodes a field default, counting toward the limits of the value r is decoding.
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

func (r *Reader) offset() int {
	return r.loaded + r.head
}

// allocItems returns how many of the left items of an allowed block to allocate at once: all when the input backs them, and
// otherwise at most chunk, and fewer the deeper the block nests.
func (r *Reader) allocItems(left, chunk int, backed bool) int {
	if backed && r.remainingInput() >= 0 {
		return left
	}
	return min(left, max(1, chunk/(r.limits.depth+1)))
}

func preallocItems(elemSize uintptr) int {
	if elemSize == 0 {
		return maxBlockPrealloc
	}
	return int(max(1, min(maxBlockPrealloc, maxBlockPreallocBytes/elemSize)))
}

func preallocFields(n, levels int) int {
	if levels > 0 {
		return min(n, maxRecursiveFields)
	}
	return n
}

func exceeds(n, size, rem int) bool {
	hi, lo := bits.Mul64(uint64(n), uint64(size))
	return hi != 0 || lo > uint64(rem)
}
