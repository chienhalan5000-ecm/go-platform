# go-platform

The technical code that every Go service of ECM shares, as a Go module with versions. Business code never goes here. Reasons:
ADR 0024 in `infra/docs/adr`.

| File | What a service gets |
|---|---|
| `config.go` | `LoadConfig`: environment variables and secret files, every problem in one message, no secret in it |
| `http.go` | `Serve`, `Handle`, `Query`, `WriteJSON`: time limits, one error format (RFC 9457), a span per request, a log line for every 401 and 403 except those of the health routes. `HandleHealth`: `/healthz` and `/readyz` |
| `postgres.go` | `OpenDatabase`. `ErrorText`: the text of an error for the log, see below. `BlamesData`: whether the data or the database is the cause |
| `telemetry.go` | `StartTelemetry`: logs as JSON with `trace_id`, traces and metrics over OTLP |

The Kafka consumer is not here, because not every service consumes events (ADR 0026). `search` is the example of a service that
uses this module.

## Values in errors

A handler returns its error, and the log gets `ErrorText` of it:

| Error of | The log gets |
|---|---|
| PostgreSQL and pgx | the text, without the values they quote |
| `strconv` | the reason only, for example "invalid syntax" |
| `url.Parse` | "a URL is not valid" |
| the HTTP client (`*url.Error`) | the reason without the URL. It can have the host, the scheme, the method, the name of a header, or a broken part of the head of the answer that the other server sent (status code, header line, `Location`, `Content-Length`, `Transfer-Encoding`), so keep user data out of these |
| **anything else** | **the whole text** |

Text that is wrapped around one of the first four is dropped. A handler must not return another error that quotes user data, for
example of `encoding/json`, `time.Parse` or `url.ParseQuery`, or its own with the input in it: return a `Problem`, or an error that names the
field only. The same goes for the source of a `CopyFrom`: PostgreSQL returns the text of its error, whatever the type was.

## Take a new version in a service

    go get github.com/chienhalan5000-ecm/go-platform@v0.1.2 && go mod tidy

This changes `go.mod` and `go.sum`, nothing else. Each service does it in its own pull request; one that turns red stays on its
old version. Which version a service has: `grep go-platform go.mod`.

The repo is private, so `go` needs access. On a machine whose own SSH key can read it:

    export GOPRIVATE=github.com/chienhalan5000-ecm/go-platform
    git config --global url.ssh://git@github.com/chienhalan5000-ecm/go-platform.insteadOf https://github.com/chienhalan5000-ecm/go-platform

## Release a version

1. Change it on a branch, with a test. The pull request is merged when CI is green.
2. Tag the merge commit with the next free number and push only the tag:

       git fetch origin && git tag -a v0.1.2 -m "What changed" origin/main && git push origin v0.1.2

   Third number: services change nothing. Second number: a service may have to change its code. From `v1.0.0` on, that is the
   first number, and from `v2` on Go wants the number in the module path too.
3. Raise the version in the services.

**Never move or reuse a tag.** `go.sum` of the services has the checksum of the code, so a moved tag stops their builds with
`SECURITY ERROR`. A mistake gets a new number.

## Give a new service access

CI and the PC read this repo with one deploy key that can only read, and only this repo. The PC has it in
`/opt/ecm/secrets/go_platform_key`. The key never goes onto another disk, into a log or into an image.

1. On the VPS, with the names of all private modules that the service reads:

       infra/tools/git/deploy-key.sh give <service> go-platform

   It stores `GO_PLATFORM_KEY` in the repo of the service, for the runs of Actions and for those of Dependabot, which cannot see the
   first one.

2. In the workflows of the service, `ci.yml` and `security.yml`, hand it to the shared workflow. `go.yml` takes it from `v1.3.0` on:

       secrets:
         go_platform_key: ${{ secrets.GO_PLATFORM_KEY }}

3. The Dockerfile and `test/run.sh` need it for `go mod download` only. See `modules/`, `Dockerfile` and `test/run.sh` in
   `search`. In `infra/compose/services/<service>.yaml` the build gets the file on the PC as the secret `go_platform_key`.

`gh secret set` drops the last line break of the key, and ssh then says `error in libcrypto`. The shared scan and `test/run.sh`
put it back.

**The key is known to somebody else:** delete it in the settings of this repo under "Deploy keys". Make a new one on the PC, add its
public half there without write access, and repeat step 1 for every Go service. The organisation has to allow deploy keys
(its settings, "Member privileges"); it does since 2026-12-30.

## Test

Docker is enough. The tests use a real PostgreSQL.

    test/run.sh up
    ../infra/ci/go/check.sh             # format, vet, staticcheck, go.mod, known vulnerabilities: the file that CI runs
    test/run.sh go test -race ./...     # seconds
    test/run.sh down
