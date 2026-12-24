# Shared by labs/start and labs/stop. Not a command of its own.
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)
STATE="$ROOT/labs/.state"
LOG="$STATE/start.log"
IMAGES=(llm-gateway:gwlab llm-gateway-harness:gwlab)
ALREADY_LOCKED=75  # what lockf answers when another process holds the lock
export LAB_PORT="${LAB_PORT:-18090}"

say_and_quit() { echo "$1" >&2; exit 1; }

dc() {
  docker compose -p gwlab --project-directory "$ROOT" \
    -f "$ROOT/compose.yaml" -f "$ROOT/labs/compose.lab.yaml" "$@"
}

# Two of these at once would undo each other's work, so only one runs on this Mac at a time.
run_alone() {
  [ -z "${LAB_LOCKED:-}" ] || return 0
  local result=0
  LAB_LOCKED=1 lockf -s -t 0 "${TMPDIR:-/tmp}/gwlab.lock" "$0" || result=$?
  [ "$result" != "$ALREADY_LOCKED" ] ||
    say_and_quit "labs/start or labs/stop is still running. Wait for it, or press Ctrl-C there."
  exit "$result"
}

require_docker() {
  docker info >/dev/null 2>&1 || say_and_quit "Docker is not running. Open Docker Desktop, then try again."
}

# The folder whose labs/start made the running lab. Empty when there is no lab.
lab_owner() {
  docker ps -a --filter label=com.docker.compose.project=gwlab \
    --format '{{.Label "com.docker.compose.project.working_dir"}}' | sort -u
}

# Another copy of the repo may have a lab running, and that one is not ours to touch.
require_own_lab() {
  local owner
  owner=$(lab_owner)
  if [ -d "$owner" ] && ! [ "$owner" -ef "$ROOT" ]; then
    say_and_quit "Another copy of the repo runs the lab. Stop it first: \"$owner/labs/stop\""
  fi
}
