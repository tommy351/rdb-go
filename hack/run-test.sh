#!/bin/bash

set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

go tool ginkgo -r --randomize-all --randomize-suites --fail-on-pending --fail-on-empty \
  --cover --coverprofile=coverage.txt --race --trace -p "$@"
