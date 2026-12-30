#!/bin/bash
# variants.sh OUT: builds test binaries of four variants of the same code: a and b identical, l with unrelated code added, s slowed on purpose.
set -euo pipefail
O=$1; P=$(cd "$(dirname "$0")" && pwd); R=$(git rev-parse --show-toplevel); mkdir -p "$O"; O=$(cd "$O" && pwd)
bash "$P/overlay.sh" "$O/overlay"
build() { # name
	for p in . ocf soe pkg/crc64; do (cd "$O/src-$1" && go test -trimpath ${2:-} -c -o "$O/$1-$(echo $p | tr './' 'r_').test" ./$p) & done; wait
}
for v in a l s; do rm -rf "$O/src-$v"; mkdir -p "$O/src-$v"; git -C "$R" archive "${REF:-448fc27}" | tar x -C "$O/src-$v"; done
cp "$P/layout.go.txt" "$O/src-l/aaa_layout.go"
cp "$P/slow.go.txt" "$O/src-s/probe_slow.go"
sed -i 's/^\tfor _, field := range \(d\|e\)\.fields {/&\n\t\tprobeSlow()/' "$O/src-s/codec_record.go"
grep -c 'probeSlow()' "$O/src-s/codec_record.go"
if [ -n "${VARIANTS:-}" ]; then for v in $VARIANTS; do build $v; done; exit; fi
for v in a l s; do build $v "-overlay=$O/overlay/overlay.json"; done
for p in r ocf soe pkg_crc64; do cp "$O/a-$p.test" "$O/b-$p.test"; done
cp -r "$O/src-a" "$O/src-b"
