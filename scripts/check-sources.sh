#!/usr/bin/env bash
# Pre-push gate: fail if employer/customer identifiers appear anywhere in the tree.
set -uo pipefail

TERMS=(
  "TfL" "Transport for London" "Rijkswaterstaat" "ConnectEast" "ASFINAG"
  "WSDOT" "MoDOT" "NHAI" "MCGM" "PMPML" "Roboform" "Keams"
  "Kapsch" "KTC" "EcoTrafiX" "Operian" "Dynac" "MLFF-G3" "VRX-3550" "DLVP"
  "TSMC" "LCTU" "Mcon" "WSUS"
  "confidential" "internal use only" "commercial in confidence"
  "172.31.255" "Network@01"
)

FAIL=0
for term in "${TERMS[@]}"; do
  if grep -rniI --exclude-dir=.git --exclude="check-sources.sh" \
       --exclude="SOURCE-POLICY.md" -- "$term" . >/dev/null 2>&1; then
    echo "BLOCKED: found '$term'"
    grep -rniI --exclude-dir=.git --exclude="check-sources.sh" \
      --exclude="SOURCE-POLICY.md" -- "$term" . | head -3
    FAIL=1
  fi
done
[ "$FAIL" -eq 1 ] && { echo ""; echo "Push blocked."; exit 1; }
echo "OK — no restricted identifiers found."
