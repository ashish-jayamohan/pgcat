#!/bin/bash
# The final runs, one after another, 10 minutes each, on the pgcat binary
# given:
#
#     ./final.sh ~/pgcat/target/release/pgcat [label]
#
# Results go in results/<mode>-<date>[-label]/. Only summary.json, meta.json and
# history.jsonl.xz of each are meant to be kept.
#
# Where Postgres finds its libraries only through DYLD_FALLBACK_LIBRARY_PATH,
# give that as PG_LIB: macOS drops DYLD_ variables on the way into bash.
set -euo pipefail
cd "$(dirname "$0")"
if [ -n "${PG_LIB:-}" ]; then export DYLD_FALLBACK_LIBRARY_PATH=$PG_LIB; fi
binary=${1:?pgcat binary}
day=$(date +%Y-%m-%d)${2:+-$2}
run() {
    mode=$1; shift
    python run.py --pgcat "$binary" --seconds 600 --out "results/$mode-$day" "$@"
}
run proxy --schedule proxy --seed 11
run shard --schedule shard --seed 12
run partition --schedule partition --seed 13
run mixed --schedule mixed --seed 14
run mixed-extended-all --schedule mixed --protocol extended-all --seed 15
rm -rf "${JEPSEN_DATA:-/tmp/pgcat-jepsen}"
