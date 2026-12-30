#!/bin/bash
# overlay.sh DIR: writes an overlay that makes testing.B report CPU time and, where the machine allows it, hardware instruction counts.
set -euo pipefail
D=$1; mkdir -p "$D"; T=$(go env GOROOT)/src/testing
sed -e 's/^type B struct {/type B struct {\n\tpCPU, pCPU0, pIns, pIns0 int64/' \
 -e 's/^\t\tb.start = highPrecisionTimeNow()/\t\tb.pCPU0, b.pIns0 = probeCPU(), probeIns()\n&/' \
 -e 's/^\t\tb.duration += highPrecisionTimeSince(b.start)/&\n\t\tb.pIns += probeIns() - b.pIns0\n\t\tb.pCPU += probeCPU() - b.pCPU0/' \
 -e 's/^\tb.duration = 0/&\n\tb.pCPU, b.pIns = 0, 0/' \
 -e 's/^\tb.previousN = n$/&\n\tb.extra["cpu-ns\/op"] = float64(b.pCPU) \/ float64(b.N)\n\tif probeFD >= 0 {\n\t\tb.extra["ins\/op"] = float64(b.pIns) \/ float64(b.N)\n\t}/' \
 "$T/benchmark.go" > "$D/benchmark.go"
cat > "$D/probe.go" <<'G'
package testing

import (
	"syscall"
	"unsafe"
)

var probeFD = openProbe()

func openProbe() int {
	var a [128]byte
	*(*uint32)(unsafe.Pointer(&a[4])) = 128
	*(*uint64)(unsafe.Pointer(&a[8])) = 1
	*(*uint64)(unsafe.Pointer(&a[40])) = 1<<1 | 1<<5 | 1<<6
	fd, _, e := syscall.RawSyscall6(298, uintptr(unsafe.Pointer(&a)), 0, ^uintptr(0), ^uintptr(0), 0, 0)
	if e != 0 {
		return -1
	}
	return int(fd)
}

func probeIns() int64 {
	if probeFD < 0 {
		return 0
	}
	var v int64
	syscall.RawSyscall(0, uintptr(probeFD), uintptr(unsafe.Pointer(&v)), 8)
	return v
}

func probeCPU() int64 {
	var ts [2]int64
	syscall.RawSyscall(228, 2, uintptr(unsafe.Pointer(&ts)), 0)
	return ts[0]*1e9 + ts[1]
}
G
printf '{"Replace":{"%s/benchmark.go":"%s/benchmark.go","%s/probe.go":"%s/probe.go"}}\n' "$T" "$D" "$T" "$D" > "$D/overlay.json"
