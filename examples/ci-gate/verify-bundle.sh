#!/usr/bin/env bash
# verify-bundle.sh — portable CI gate for chronos.flight-bundle/v1 evidence.
#
# Verifies a signed flight-recorder bundle with the zero-dependency Python
# reference verifier and fails the build unless EVERY check passes:
#   format, checksum_sha256, workflow_hash, Ed25519 signature (pinned key).
#
# A pinned --pubkey doubles as "require signed": unsigned bundles fail.
#
# Usage:
#   ./verify-bundle.sh BUNDLE.json --pubkey attest.pub.pem
#   ./verify-bundle.sh BUNDLE.json --pubkey-hex <64-hex-chars>
#
# Env:
#   CHRONOS_VERIFY_SCRIPT  path to tools/verify.py (default: auto-detect
#                          relative to this script's repo checkout)
#
# Exit codes: 0 pass · 1 verification failure · 2 usage/IO error.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VERIFY="${CHRONOS_VERIFY_SCRIPT:-${SCRIPT_DIR}/../../tools/verify.py}"

if [ $# -lt 1 ]; then
  echo "usage: $0 BUNDLE.json [--pubkey FILE | --pubkey-hex HEX]" >&2
  exit 2
fi

BUNDLE="$1"; shift

if [ ! -f "${VERIFY}" ]; then
  echo "verify.py not found at ${VERIFY} — set CHRONOS_VERIFY_SCRIPT" >&2
  exit 2
fi
if [ ! -f "${BUNDLE}" ]; then
  echo "bundle not found: ${BUNDLE}" >&2
  exit 2
fi

echo "== chronos flight-bundle CI gate =="
echo "bundle : ${BUNDLE}"
echo "verify : ${VERIFY} (reference verifier, L0-L3)"
echo

python3 "${VERIFY}" "${BUNDLE}" --json "$@"
