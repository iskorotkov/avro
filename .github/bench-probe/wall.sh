#!/bin/bash
# wall.sh BIN OUT SECONDS: interleaved rounds, a fresh process for each variant and package, order rotated every round.
set -uo pipefail
B=$(cd "$1" && pwd); mkdir -p "$2"; O=$(cd "$2" && pwd); V=(a b l s); END=$((SECONDS + $3)); export GOGC=off GOMEMLIMIT=1GiB
one() { # variant count benchtime file
	for p in r ocf soe pkg_crc64; do d=${p/r/.}; case $p in r) d=. ;; pkg_crc64) d=pkg/crc64 ;; *) d=$p ;; esac
		(cd "$B/src-$1/$d" && "$B/$1-$p.test" -test.run '^$' -test.bench . -test.benchmem -test.count "$2" -test.benchtime "$3" >> "$O/$4.txt" 2>&1); done
}
S=$SECONDS; one a 10 20ms seq-a; one b 10 20ms seq-b; echo "sequential $((SECONDS - S))s" >> "$O/time.txt"
i=0; S=$SECONDS
while ((SECONDS < END)); do for k in 0 1 2 3; do one "${V[$(((i + k) % 4))]}" 1 20ms "$i-${V[$(((i + k) % 4))]}"; done; i=$((i + 1)); done
echo "interleaved rounds=$i $((SECONDS - S))s" >> "$O/time.txt"
