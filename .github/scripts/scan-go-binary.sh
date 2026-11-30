#!/usr/bin/env bash
# Report-only vulnerability scan of one built Go binary.
#
#   govulncheck  Go stdlib + every module the binary was built with (Go vuln DB)
#   trivy        the same binary, Aqua's DB      (pinned image, as in go-ci)
#   grype        the same binary, Anchore's DB   (pinned image, as in go-ci)
#
# usage: scan-go-binary.sh <binary> <out-dir>
#
# Writes <out-dir>/report.md (also appended to $GITHUB_STEP_SUMMARY when set)
# and each scanner's raw JSON. Findings and scanner failures are reported and
# never make this script exit non-zero: it must not block a build or release.
set +e -uo pipefail

BIN="$1"
OUT="$2"
GOVULNCHECK_VERSION="${GOVULNCHECK_VERSION:-v1.10.0}"
TRIVY_IMAGE="${TRIVY_IMAGE:-aquasec/trivy:0.76.2}"
GRYPE_IMAGE="${GRYPE_IMAGE:-anchore/grype:v0.122.1}"

NAME=$(basename "$BIN")
mkdir -p "$OUT/scan"
REPORT="$OUT/report.md"
FINDINGS="$OUT/findings.json"   # one array, all scanners, one shape
echo '[]' > "$FINDINGS"

add_findings() {  # add_findings <scanner> <normalised-json-file>
  jq -s --arg s "$1" '.[0] + (.[1] | map(. + {scanner: $s}))' "$FINDINGS" "$2" > "$FINDINGS.tmp" \
    && mv "$FINDINGS.tmp" "$FINDINGS"
}

STATUS=()   # one "| scanner | result |" row per tool

if [ ! -f "$BIN" ]; then
  echo "::warning::scan-go-binary: $BIN does not exist - nothing scanned."
  printf '## Vulnerability scan\n\n`%s` was not found, nothing was scanned.\n' "$BIN" > "$REPORT"
  [ -n "${GITHUB_STEP_SUMMARY:-}" ] && cat "$REPORT" >> "$GITHUB_STEP_SUMMARY"
  exit 0
fi
cp "$BIN" "$OUT/scan/$NAME"
GOV=$(go version "$BIN" 2>/dev/null | awk '{print $NF}')

# --- govulncheck ------------------------------------------------------------
# -scan=module reports each vulnerable module version (what image scanners
# do) and needs no symbol table, so -s -w builds are fine.
if GOBIN="$OUT/bin" go install "golang.org/x/vuln/cmd/govulncheck@${GOVULNCHECK_VERSION}" > "$OUT/govulncheck-install.log" 2>&1 \
   && "$OUT/bin/govulncheck" -mode=binary -scan=module -format=json "$BIN" > "$OUT/govulncheck.json" 2> "$OUT/govulncheck.err" \
   && jq -s -e 'any(.[]; has("config"))' "$OUT/govulncheck.json" > /dev/null 2>&1; then
  jq -s '
    (map(select(.osv) | .osv) | map({key: .id, value: .}) | from_entries) as $osv
    | [ .[] | select(.finding) | .finding ] | group_by(.osv)
    | map({
        id: .[0].osv,
        cve: (($osv[.[0].osv].aliases // []) | map(select(startswith("CVE-"))) | join(", ")),
        severity: "-",
        package: (map(.trace[0].module) | unique | join(", ")),
        version: (map(.trace[0].version) | unique | join(", ")),
        fix: (map(.fixed_version // empty) | unique | join(", "))
      })' "$OUT/govulncheck.json" > "$OUT/govulncheck.norm.json"
  add_findings govulncheck "$OUT/govulncheck.norm.json"
  STATUS+=("| govulncheck ${GOVULNCHECK_VERSION} | $(jq length "$OUT/govulncheck.norm.json") |")
else
  echo "::warning::govulncheck did not run on $NAME: $(tail -1 "$OUT/govulncheck.err" 2> /dev/null || tail -1 "$OUT/govulncheck-install.log")"
  STATUS+=("| govulncheck ${GOVULNCHECK_VERSION} | did not run |")
fi

# --- trivy / grype (directory scan of the binary) -----------------------------
if command -v docker > /dev/null 2>&1 && docker info > /dev/null 2>&1; then
  if docker run --rm -v "$OUT/scan:/scan:ro" "$TRIVY_IMAGE" rootfs --quiet --scanners vuln --format json /scan \
       > "$OUT/trivy.json" 2> "$OUT/trivy.err"; then
    jq '[ .Results[]? | .Vulnerabilities[]? | {
            id: .VulnerabilityID,
            cve: (if (.VulnerabilityID | startswith("CVE-")) then .VulnerabilityID else "" end),
            severity: (.Severity // "unknown" | ascii_downcase),
            package: .PkgName, version: .InstalledVersion, fix: (.FixedVersion // "")
          } ]' "$OUT/trivy.json" > "$OUT/trivy.norm.json"
    add_findings trivy "$OUT/trivy.norm.json"
    STATUS+=("| trivy (\`${TRIVY_IMAGE}\`) | $(jq length "$OUT/trivy.norm.json") |")
  else
    echo "::warning::trivy did not run on $NAME: $(tail -1 "$OUT/trivy.err")"
    STATUS+=("| trivy (\`${TRIVY_IMAGE}\`) | did not run |")
  fi

  if docker run --rm -v "$OUT/scan:/scan:ro" "$GRYPE_IMAGE" dir:/scan -o json \
       > "$OUT/grype.json" 2> "$OUT/grype.err"; then
    jq '[ .matches[]? | {
            id: .vulnerability.id,
            cve: ([.vulnerability.id] + [.relatedVulnerabilities[]?.id] | map(select(startswith("CVE-"))) | unique | join(", ")),
            severity: (.vulnerability.severity // "unknown" | ascii_downcase),
            package: .artifact.name, version: .artifact.version,
            fix: ((.vulnerability.fix.versions // []) | join(", "))
          } ]' "$OUT/grype.json" > "$OUT/grype.norm.json"
    add_findings grype "$OUT/grype.norm.json"
    STATUS+=("| grype (\`${GRYPE_IMAGE}\`) | $(jq length "$OUT/grype.norm.json") |")
  else
    echo "::warning::grype did not run on $NAME: $(tail -1 "$OUT/grype.err")"
    STATUS+=("| grype (\`${GRYPE_IMAGE}\`) | did not run |")
  fi
else
  echo "::warning::docker is not available - trivy and grype skipped."
  STATUS+=("| trivy | skipped (no docker) |" "| grype | skipped (no docker) |")
fi

# --- report -------------------------------------------------------------------
{
  echo "## Vulnerability scan: \`$NAME\`"
  echo ""
  echo "Built with \`${GOV:-unknown Go}\`. Report only: findings do not fail this job."
  echo ""
  echo "| Scanner | Findings |"
  echo "| --- | --- |"
  printf '%s\n' "${STATUS[@]}"
  echo ""
  if [ "$(jq length "$FINDINGS")" -gt 0 ]; then
    echo "| Scanner | ID | CVE | Severity | Module | Version | Fix |"
    echo "| --- | --- | --- | --- | --- | --- | --- |"
    jq -r '
      def esc: (. // "") | tostring | gsub("\\|"; "&#124;");
      sort_by((if .fix == "" then 1 else 0 end), .package, .id) | .[]
      | "| \(.scanner) | \(.id | esc) | \(if .cve == "" then "-" else (.cve | esc) end) | \(.severity) | `\(.package | esc)` | `\(.version | esc)` | \(if .fix == "" then "❌ no fix" else "✅ " + (.fix | esc) end) |"
    ' "$FINDINGS"
    echo ""
    echo "_✅ rows can be fixed by bumping that module. Raw JSON per scanner is in the job artifact._"
  else
    echo "No vulnerabilities found by the scanners that ran."
  fi
} > "$REPORT"

[ -n "${GITHUB_STEP_SUMMARY:-}" ] && cat "$REPORT" >> "$GITHUB_STEP_SUMMARY"
TOTAL=$(jq length "$FINDINGS")
FIXABLE=$(jq '[.[] | select(.fix != "")] | length' "$FINDINGS")
if [ "$TOTAL" -gt 0 ]; then
  echo "::warning::$NAME: $TOTAL vulnerability finding(s), $FIXABLE with a fix. See the job summary."
fi
exit 0
