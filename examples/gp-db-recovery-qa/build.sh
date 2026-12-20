#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

fixture=examples/gp-db-recovery-qa
tar -cf - go.mod go.sum go.work go.work.sum component-sdk/go.mod registered-components/go.mod "$fixture/Dockerfile" "$fixture/"*.go \
  | docker build --file "$fixture/Dockerfile" --tag "${1:-gp-db-recovery-qa:local}" -
