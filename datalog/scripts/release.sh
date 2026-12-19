#!/usr/bin/env bash
set -euo pipefail

# Automates cutting a multi-module release of swdunlop.dev/pkg/datalog in
# dependency order:
#   1. Tag & push datalog/<ver>
#   2. Bump parquetedb/go.mod to datalog <ver>, commit, tag & push datalog/parquetedb/<ver>
#   3. Bump s3source, cmd/datalog, examples to <ver>, commit, tag & push
#      datalog/parquetedb/s3source/<ver> and datalog/cmd/datalog/<ver>
#   4. Verify all 5 modules with scripts/test-all.sh and go install cmd/datalog@<ver>

if [[ $# -ne 1 ]]; then
  echo "usage: $0 vX.Y.Z" >&2
  exit 2
fi

VER="$1"
if [[ ! "$VER" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "error: version must look like vX.Y.Z (got: $VER)" >&2
  exit 2
fi

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"
export GOWORK=off

if [[ -f go.work || -f go.work.sum ]]; then
  echo "error: remove temporary go.work / go.work.sum before releasing" >&2
  exit 1
fi

BRANCH="$(git rev-parse --abbrev-ref HEAD)"
if [[ "$BRANCH" != "main" ]]; then
  echo "error: releases must be cut from main (currently on $BRANCH)" >&2
  exit 1
fi

if [[ -n "$(git status --porcelain -- .)" ]]; then
  echo "error: working tree under datalog/ is not clean; commit changes first" >&2
  git status --short -- . >&2
  exit 1
fi

TAGS=(
  "datalog/$VER"
  "datalog/parquetedb/$VER"
  "datalog/parquetedb/s3source/$VER"
  "datalog/cmd/datalog/$VER"
)
for tag in "${TAGS[@]}"; do
  if git rev-parse -q --verify "refs/tags/$tag" >/dev/null; then
    echo "error: tag $tag already exists locally" >&2
    exit 1
  fi
done

echo "==> [1/4] Tagging and pushing datalog/$VER..."
git tag -a "datalog/$VER" -m "datalog $VER"
git push origin main "datalog/$VER"

echo "==> [2/4] Updating, tagging, and pushing datalog/parquetedb/$VER..."
go -C parquetedb mod edit -require="swdunlop.dev/pkg/datalog@$VER"
GOPROXY=direct go -C parquetedb mod tidy
git add parquetedb/go.mod parquetedb/go.sum
git commit -m "parquetedb: require swdunlop.dev/pkg/datalog $VER"
git tag -a "datalog/parquetedb/$VER" -m "datalog/parquetedb $VER"
git push origin main "datalog/parquetedb/$VER"

echo "==> [3/4] Updating, tagging, and pushing s3source, cmd/datalog, examples ($VER)..."
go -C parquetedb/s3source mod edit \
  -require="swdunlop.dev/pkg/datalog/parquetedb@$VER" \
  -require="swdunlop.dev/pkg/datalog@$VER"
GOPROXY=direct go -C parquetedb/s3source mod tidy

go -C cmd/datalog mod edit \
  -require="swdunlop.dev/pkg/datalog@$VER" \
  -require="swdunlop.dev/pkg/datalog/parquetedb@$VER"
GOPROXY=direct go -C cmd/datalog mod tidy

go -C examples mod edit \
  -require="swdunlop.dev/pkg/datalog@$VER" \
  -require="swdunlop.dev/pkg/datalog/parquetedb@$VER"
GOPROXY=direct go -C examples mod tidy

git add \
  parquetedb/s3source/go.mod parquetedb/s3source/go.sum \
  cmd/datalog/go.mod cmd/datalog/go.sum \
  examples/go.mod examples/go.sum
git commit -m "s3source,cmd/datalog,examples: require datalog and parquetedb $VER"
git tag -a "datalog/parquetedb/s3source/$VER" -m "datalog/parquetedb/s3source $VER"
git tag -a "datalog/cmd/datalog/$VER" -m "datalog/cmd/datalog $VER"
git push origin main "datalog/parquetedb/s3source/$VER" "datalog/cmd/datalog/$VER"

echo "==> [4/4] Verifying published $VER release..."
./scripts/test-all.sh
GOPROXY=direct go install "swdunlop.dev/pkg/datalog/cmd/datalog@$VER"
datalog --version
echo "==> Released $VER successfully."
