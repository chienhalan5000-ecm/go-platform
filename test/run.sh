#!/usr/bin/env bash
# Runs the tests in containers; needs Docker only. The shared CI (go.yml in infra) calls the same commands:
#   test/run.sh up            start PostgreSQL and the Go container
#   test/run.sh exec <command>  run a command in the Go container; the shared checks of the CI use it: ../infra/ci/go/check.sh
#   test/run.sh check         checks of this repo only, there are none
#   test/run.sh go <args>     run the go command, for example: go test -race ./...
#   test/run.sh down          remove everything that "up" created
set -euo pipefail
cd "$(dirname "$0")"
in_go() { docker compose exec -T go "$@"; }

case "${1:-}" in
up) docker compose up -d --wait ;;
exec)
  shift
  in_go "$@"
  ;;
check)
  echo "nothing here, the shared checks are all: ../infra/ci/go/check.sh"
  ;;
go) in_go "$@" ;;
down) docker compose down --volumes ;;
*)
  echo "usage: test/run.sh up | go <args> | exec <command> | check | down" >&2
  exit 2
  ;;
esac
