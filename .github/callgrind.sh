#!/bin/bash
# Runs a benchmark binary under Callgrind and prints instructions/op in place of ns/op.
# Usage: go test -bench=. -ldflags=-s=false -exec="$PWD/.github/callgrind.sh"
# Benchmarks must use b.Loop: b.N runs a benchmark several times, and the counts don't tell which one is reported.
set -euo pipefail

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# One thread and no garbage collection make runs repeatable. Callgrind crashes on the signals of async preemption.
GOMAXPROCS=1 GOGC=off GODEBUG=asyncpreemptoff=1 valgrind --quiet --tool=callgrind --callgrind-out-file="$tmp/count" \
  --zero-before='testing.(*B).ResetTimer' --dump-before='testing.(*B).StopTimer' "$@" > "$tmp/output"

# Callgrind writes a file with a count each time a timer stops. Those that mention stopOrScaleBLoop hold a b.Loop.
ls -v "$tmp"/count.* | xargs grep -l stopOrScaleBLoop | xargs awk '/^totals:/ { print $2 }' > "$tmp/counts"

awk -v counts="$tmp/counts" '
  /^Benchmark/ {
    if ((getline count < counts) <= 0) mismatch = 1
    $3 = sprintf("%.1f", count / $2)
    $4 = "instructions/op"
    sub(/ [0-9.]+ MB\/s/, "")
  }
  { print }
  END {
    if (mismatch || (getline < counts) > 0) {
      print "callgrind.sh: the number of counts and benchmarks differs" > "/dev/stderr"
      exit 1
    }
  }
' "$tmp/output"
