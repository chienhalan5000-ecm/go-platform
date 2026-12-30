#!/usr/bin/env bash
# Runs the tests in containers; needs Docker only. The shared CI (go.yml in infra) calls the same commands:
#   test/run.sh up            start PostgreSQL and the Go container
#   test/run.sh check         format, vet, staticcheck, go.mod, known vulnerabilities
#   test/run.sh go <args>     run the go command, for example: go test -race ./...
#   test/run.sh down          remove everything that "up" created
set -euo pipefail
cd "$(dirname "$0")"
in_go() { docker compose exec -T go "$@"; }

case "${1:-}" in
up) docker compose up -d --wait ;;
check)
  unformatted=$(in_go gofmt -l .)
  [ -z "$unformatted" ] || { echo "not formatted: $unformatted" >&2; exit 1; }
  in_go go vet ./...
  in_go go mod tidy -diff
  in_go go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./...
  in_go go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
  ;;
go) in_go "$@" ;;
down) docker compose down --volumes ;;
*)
  echo "usage: test/run.sh up | check | go <args> | down" >&2
  exit 2
  ;;
esac
