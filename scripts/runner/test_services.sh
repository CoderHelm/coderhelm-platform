#!/bin/sh
# Starts real databases through the runner's compose check, and shows that
# files it refuses start nothing. CI only, on Linux with Docker.
# Usage: test_services.sh <scratch folder>, from services/.
set -eu

if [ -z "${CI:-}" ]; then
	echo "this runs in CI only: it starts containers" >&2
	exit 1
fi
docker version >/dev/null
docker compose version
log="$1/services.log"
CODERHELM_REAL_DOCKER=1 CODERHELM_REAL_COMPOSE=$(command -v docker) cargo test -p coderhelm-runner --lib -- \
	--ignored --nocapture --test-threads=1 services::tests::real_ >"$log" 2>&1 || {
	tail -120 "$log"
	exit 1
}
tail -60 "$log"
# A test that never ran is not a pass.
grep -q "test result: ok. 4 passed" "$log"
