#!/bin/sh
set -eu

cd "$(dirname "$0")/.."

echo "Checking formatting..."
unformatted="$(gofmt -l src)"
if [ -n "$unformatted" ]; then
  printf 'The following files need formatting:\n%s\n' "$unformatted" >&2
  exit 1
fi

echo "Running go vet..."
go vet ./src/...

echo "Running tests with race detector..."
go test -race ./src/...

echo "Building..."
go build -o /dev/null ./src/cmd/mautrix-xmpp

echo "Running release helper tests..."
python3 -m unittest discover -s scripts/release -p 'test_*.py'
