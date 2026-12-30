#!/bin/bash
# layouts.sh BIN OUT N: alternating rounds where every round uses a differently ordered link of each variant.
set -uo pipefail
B=$(cd "$1" && pwd); mkdir -p "$2"; O=$(cd "$2" && pwd); S=$SECONDS
for i in $(seq "$3"); do for v in a l s; do case $v in a) k=1 ;; l) k=2 ;; s) k=3 ;; esac
	(cd "$B/src-$v" && go test -trimpath -c "-ldflags=-randlayout=$((i * 10 + k))" -o "$B/rl-$v-$i.test" .); done; done
echo "links $((SECONDS - S))s" >> "$O/time.txt"; S=$SECONDS; export GOGC=off GOMEMLIMIT=1GiB; V=(a l s)
for i in $(seq "$3"); do for k in 0 1 2; do v=${V[$(((i + k) % 3))]}
	(cd "$B/src-$v" && "$B/rl-$v-$i.test" -test.run '^$' -test.bench . -test.benchtime 20ms > "$O/$i-$v.txt" 2>&1); done; done
echo "rounds $((SECONDS - S))s" >> "$O/time.txt"
