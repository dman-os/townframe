#!/usr/bin/env bash
set -euo pipefail
export PATH="$PWD/node_modules/.bin:$PATH"
mkdir -p wit/deps
cp -r node_modules/@bytecodealliance/jco/lib/wit/builtin/0.3.0/* wit/deps/
esbuild "${1:-guest.ts}" --define:FIXTURE_PORT="${PASEO_PORT2:?set loopback fixture port}" --bundle --define:global=globalThis --format=esm --external:wasi:* --outfile=bundle.js
# Diagnostic only: obtain the tool's trap component, not its outer wrapper (which
# would trap P3 HTTP too). Rename its P3 exports so WAC plugs ONLY P2 imports.
case "${BACKEND:-jco}" in
  jco)
    build=(jco componentize bundle.js -w wit -n nodule --backend qjs)
    stub=--backend-qjs-stub-wasi ;;
  direct)
    build=(componentize-qjs -w wit -n nodule -j bundle.js)
    stub=--stub-wasi ;;
  *) exit 2 ;;
esac
"${build[@]}" -o direct.wasm
"${build[@]}" "$stub" -o stub.wasm
wasm-tools print stub.wasm | sed -n '/^  (component (;1;)/,/^  )$/p' | sed -E '/^    \(export .*@0.3.0/s/wasi:/unused:/' > traps.wat
wasm-tools parse traps.wat -o traps.wasm
wac plug direct.wasm --plug traps.wasm -o linked.wasm
wasm-tools validate linked.wasm --features all
wasm-tools component wit linked.wasm > linked.wit
sed -n '1,/^}/p' linked.wit
if grep -q 'import .*@0\.2\.' linked.wit; then exit 1; fi
grep -q 'import wasi:http/client@0.3.0;' linked.wit
grep -q 'export wasi:http/handler@0.3.0;' linked.wit
wc -c bundle.js direct.wasm linked.wasm
