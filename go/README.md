# italia-corpus (Go CLI)

Standalone Go implementation of the read and verify commands from `italia_corpus.cli`: `get`, `search`, and `verify`.

It uses pure-Go [`modernc.org/sqlite`](https://pkg.go.dev/modernc.org/sqlite) with FTS5 built in, so it compiles as a static binary with `CGO_ENABLED=0` and no C toolchain.

## Build

```sh
CGO_ENABLED=0 go build -o bin/italia-corpus .
```

## Usage

Retrieve a full act or a specific article (plain text or JSON):

```sh
./bin/italia-corpus get --urn urn:nir:stato:legge:1990-08-07;241 --database corpus.sqlite
./bin/italia-corpus get --urn urn:nir:stato:legge:1990-08-07;241 --article art-1 --vigente-al 2020-01-01 --database corpus.sqlite --json
```

Full-text search across acts (or articles valid on a date):

```sh
./bin/italia-corpus search "procedimento amministrativo" --limit 10 --database corpus.sqlite
./bin/italia-corpus search "procedimento" --vigente-al 2020-01-01 --database corpus.sqlite --json
```

Verify a downloaded snapshot directory (`SHA256SUMS`, `manifest.json`, `urn-index.json`, and `corpus.sqlite`):

```sh
./bin/italia-corpus verify /path/to/snapshot
```

## Test

```sh
CGO_ENABLED=0 go vet ./...
CGO_ENABLED=0 go test -v ./...
```
