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

echo "Checking Markdown links..."
python3 - <<'PY'
import os, re, sys
bad = []
for base, dirs, files in os.walk("."):
    dirs[:] = [d for d in dirs if d != ".git"]
    for name in files:
        if not name.endswith(".md"):
            continue
        path = os.path.join(base, name)
        text = open(path, encoding="utf-8").read()
        for target in re.findall(r"\[[^\]]*\]\(([^)]+)\)", text):
            target = target.split("#", 1)[0]
            if not target or "://" in target or target.startswith("mailto:"):
                continue
            resolved = os.path.normpath(os.path.join(base, target))
            if not os.path.exists(resolved):
                bad.append(f"{path}: {target}")
if bad:
    print("\n".join(bad), file=sys.stderr)
    sys.exit(1)
PY

echo "Running release helper tests..."
python3 -m unittest discover -s scripts/release -p 'test_*.py'
