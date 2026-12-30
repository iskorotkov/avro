package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	longRun     = 4 * time.Millisecond // Native time of the long run; start-up noise is under 1% of it.
	minLongRun  = 8                    // Iterations of the long run for the slowest benchmarks.
	repeatAbove = 2.0                  // Percent; benchmarks that differ more after one count are counted again.
	repeats     = 4
	memoryRuns  = 5
)

var (
	benchLine = regexp.MustCompile(`(?m)^(Benchmark\S+)\s+\d+\s+([\d.]+) ns/op(.*)$`)
	countLine = regexp.MustCompile(`I\s+refs:\s+([\d,]+)`)
)

// result holds the samples of one benchmark; one of the sides is empty if only the other version has it.
type result struct {
	Name         string
	Instructions samples
	Bytes        samples
	Allocs       samples
}

type samples struct{ Old, New []float64 }

type benchmark struct {
	result

	dir     string // Package directory, relative to the module root.
	pattern string
	n       int
}

// binaries maps a package directory to its test binary.
type binaries struct {
	root  string
	paths map[string]string
}

func compare(ctx context.Context, oldRoot, newRoot string, shard, shards, workers int) ([]result, error) {
	tmp, err := os.MkdirTemp("", "benchcount")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(tmp) }()

	oldBins, err := build(ctx, oldRoot, filepath.Join(tmp, "old"))
	if err != nil {
		return nil, err
	}
	newBins, err := build(ctx, newRoot, filepath.Join(tmp, "new"))
	if err != nil {
		return nil, err
	}

	benches, results, err := match(ctx, oldBins, newBins)
	if err != nil {
		return nil, err
	}
	if shard > 0 {
		results = nil
	}
	benches = pickShard(benches, shard, shards)

	measure := func(benches []*benchmark, times int) error {
		return forEach(ctx, workers, benches, times, func(ctx context.Context, b *benchmark, mu *sync.Mutex) error {
			before, err := countPerOp(ctx, oldBins, b)
			if err != nil {
				return err
			}
			after, err := countPerOp(ctx, newBins, b)
			if err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			b.Instructions.Old = append(b.Instructions.Old, before)
			b.Instructions.New = append(b.Instructions.New, after)
			return nil
		})
	}
	if err := measure(benches, 1); err != nil {
		return nil, err
	}
	var differing []*benchmark
	for _, b := range benches {
		if d := b.Instructions.delta(); d > repeatAbove || d < -repeatAbove {
			differing = append(differing, b)
		}
	}
	if err := measure(differing, repeats); err != nil {
		return nil, err
	}

	err = forEach(ctx, workers, benches, 1, func(ctx context.Context, b *benchmark, _ *sync.Mutex) error {
		var err error
		if b.Bytes.Old, b.Allocs.Old, err = measureMemory(ctx, oldBins, b); err != nil {
			return err
		}
		b.Bytes.New, b.Allocs.New, err = measureMemory(ctx, newBins, b)
		return err
	})
	if err != nil {
		return nil, err
	}

	for _, b := range benches {
		results = append(results, b.result)
	}
	return results, nil
}

// build compiles the tests of every package that has benchmarks.
func build(ctx context.Context, root, out string) (binaries, error) {
	bins := binaries{root: root, paths: map[string]string{}}
	files, err := exec.CommandContext(ctx, "git", "-C", root, "grep", "-lE", "^func Benchmark", "--", "*_test.go").Output() //nolint:gosec // The directory comes from the workflow.
	if err != nil {
		return bins, fmt.Errorf("finding benchmarks in %s: %w", root, err)
	}
	for file := range strings.Lines(string(files)) {
		dir := filepath.Dir(strings.TrimSpace(file))
		if bins.paths[dir] != "" {
			continue
		}
		bins.paths[dir] = filepath.Join(out, dir, "bench.test")
		cmd := exec.CommandContext(ctx, "go", "test", "-trimpath", "-c", "-o", bins.paths[dir], "./"+dir) //nolint:gosec // The directory was listed by git.
		cmd.Dir = root
		if output, err := cmd.CombinedOutput(); err != nil {
			return bins, fmt.Errorf("building %s in %s: %w\n%s", dir, root, err, output)
		}
	}
	return bins, nil
}

// match lists the benchmarks that both versions have, and results without samples for the others.
func match(ctx context.Context, oldBins, newBins binaries) ([]*benchmark, []result, error) {
	before, err := timeAll(ctx, oldBins, "5ms")
	if err != nil {
		return nil, nil, err
	}
	after, err := timeAll(ctx, newBins, "1x")
	if err != nil {
		return nil, nil, err
	}

	var (
		both []*benchmark
		one  []result
	)
	for key, nsPerOp := range before {
		if _, ok := after[key]; !ok {
			one = append(one, result{Name: key.String(), Instructions: samples{Old: []float64{0}}})
			continue
		}
		both = append(both, &benchmark{
			result:  result{Name: key.String()},
			dir:     key.dir,
			pattern: exactPattern(key.name),
			n:       max(minLongRun, int(float64(longRun.Nanoseconds())/nsPerOp)),
		})
	}
	for key := range after {
		if _, ok := before[key]; !ok {
			one = append(one, result{Name: key.String(), Instructions: samples{New: []float64{0}}})
		}
	}
	return both, one, nil
}

type benchmarkKey struct{ dir, name string }

func (k benchmarkKey) String() string {
	return strings.TrimPrefix(k.dir+"/", "./") + strings.TrimPrefix(k.name, "Benchmark")
}

func timeAll(ctx context.Context, bins binaries, benchtime string) (map[benchmarkKey]float64, error) {
	times := map[benchmarkKey]float64{}
	for dir := range bins.paths {
		out, err := bins.run(ctx, nil, dir, "-test.bench=.", "-test.benchtime="+benchtime)
		if err != nil {
			return nil, err
		}
		for _, m := range benchLine.FindAllSubmatch(out, -1) {
			nsPerOp, err := strconv.ParseFloat(string(m[2]), 64)
			if err != nil {
				return nil, err
			}
			times[benchmarkKey{dir, string(m[1])}] = max(nsPerOp, 0.1)
		}
	}
	return times, nil
}

// countPerOp subtracts a short run from a long one, so that starting the process and setting up the benchmark cancel out.
func countPerOp(ctx context.Context, bins binaries, b *benchmark) (float64, error) {
	short := max(2, b.n/20)
	base, err := countInstructions(ctx, bins, b, short)
	if err != nil {
		return 0, err
	}
	total, err := countInstructions(ctx, bins, b, b.n)
	if err != nil {
		return 0, err
	}
	return (total - base) / float64(b.n-short), nil
}

func countInstructions(ctx context.Context, bins binaries, b *benchmark, n int) (float64, error) {
	valgrind := []string{"valgrind", "--tool=cachegrind", "--cache-sim=no", "--cachegrind-out-file=/dev/null"}
	out, err := bins.run(ctx, valgrind, b.dir, "-test.bench="+b.pattern, fmt.Sprintf("-test.benchtime=%dx", n))
	if err != nil {
		return 0, err
	}
	m := countLine.FindSubmatch(out)
	if m == nil || !benchLine.Match(out) {
		return 0, fmt.Errorf("%s: no count in output:\n%s", b.Name, out)
	}
	return strconv.ParseFloat(strings.ReplaceAll(string(m[1]), ",", ""), 64)
}

func measureMemory(ctx context.Context, bins binaries, b *benchmark) (bytesPerOp, allocsPerOp []float64, err error) {
	out, err := bins.run(ctx, nil, b.dir, "-test.bench="+b.pattern, "-test.benchmem",
		fmt.Sprintf("-test.benchtime=%dx", b.n), fmt.Sprintf("-test.count=%d", memoryRuns))
	if err != nil {
		return nil, nil, err
	}
	for _, m := range benchLine.FindAllSubmatch(out, -1) {
		fields := strings.Fields(string(m[3]))
		for i := 0; i+1 < len(fields); i += 2 {
			value, err := strconv.ParseFloat(fields[i], 64)
			if err != nil {
				return nil, nil, err
			}
			switch fields[i+1] {
			case "B/op":
				bytesPerOp = append(bytesPerOp, value)
			case "allocs/op":
				allocsPerOp = append(allocsPerOp, value)
			}
		}
	}
	return bytesPerOp, allocsPerOp, nil
}

// run executes the test binary of dir on one thread and without garbage collection, so that repeated runs do the same work.
func (b binaries) run(ctx context.Context, wrapper []string, dir string, args ...string) ([]byte, error) {
	command := slices.Concat(wrapper, []string{b.paths[dir], "-test.run=^$"}, args)
	cmd := exec.CommandContext(ctx, command[0], command[1:]...) //nolint:gosec // The binaries were built above.
	cmd.Dir = filepath.Join(b.root, dir)
	cmd.Env = append(os.Environ(), "GOMAXPROCS=1", "GOGC=off")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("%s: %w\n%s", strings.Join(command, " "), err, out)
	}
	return bytes.TrimSpace(out), nil
}

// forEach calls fn the given number of times for each benchmark, several at once, and joins the errors.
func forEach(
	ctx context.Context, workers int, benches []*benchmark, times int,
	fn func(context.Context, *benchmark, *sync.Mutex) error,
) error {
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs error
	)
	slots := make(chan struct{}, workers)
	for range times {
		for _, b := range benches {
			slots <- struct{}{}
			wg.Go(func() {
				defer func() { <-slots }()
				if err := fn(ctx, b, &mu); err != nil {
					mu.Lock()
					defer mu.Unlock()
					errs = errors.Join(errs, err)
				}
			})
		}
	}
	wg.Wait()
	return errs
}

func pickShard(benches []*benchmark, shard, shards int) []*benchmark {
	slices.SortFunc(benches, func(a, b *benchmark) int { return strings.Compare(a.Name, b.Name) })
	var picked []*benchmark
	for i, b := range benches {
		if i%shards == shard {
			picked = append(picked, b)
		}
	}
	return picked
}

// exactPattern matches one benchmark; go test matches each part of the name between slashes on its own.
func exactPattern(name string) string {
	parts := strings.Split(name, "/")
	for i, part := range parts {
		parts[i] = "^" + regexp.QuoteMeta(part) + "$"
	}
	return strings.Join(parts, "/")
}
