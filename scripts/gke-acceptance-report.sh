#!/usr/bin/env bash
# GKE acceptance report (#574): classifies one evidence bundle and checks that
# no run-scoped resource is left in the project after destroy.
#
#   scripts/gke-acceptance-report.sh classify <evidence-dir>
#   scripts/gke-acceptance-report.sh inventory <project> <run-id>
#
# classify writes <evidence-dir>/report.json and exits 0 (also for a failed run),
# or exits 2 when the dir does not exist. inventory prints one
# `leftover <kind> <name>` line per run-scoped resource, then `clean` or
# `uncertain` as the last line. It exits 0 only for `clean`.

set -euo pipefail

usage() {
  echo "usage: $0 classify <evidence-dir> | inventory <project> <run-id>" >&2
  return 2
}

# Last non-empty line of a file (empty when there is none).
last_line() {  # <file>
  grep -v '^[[:space:]]*$' "$1" | tail -n 1 || true
}

# 0 when the last line of the phase log of <name> is `phase <name> failed`.
phase_failed() {  # <dir> <name>
  local dir="$1" name="$2" f
  for f in "$dir"/phase-*-"$name".log; do
    [[ -f "$f" ]] || continue
    if [[ "$(last_line "$f")" == "phase $name failed" ]]; then
      return 0
    fi
  done
  return 1
}

# Value of KEY in a KEY=value file, read without sourcing it.
env_value() {  # <file> <key>
  [[ -f "$1" ]] || return 0
  grep "^$2=" "$1" | head -n 1 | cut -d= -f2- || true
}

# String value of a top-level key of a JSON file; empty when missing or null.
json_string() {  # <file> <key>
  [[ -f "$1" ]] || return 0
  jq -r --arg k "$2" '.[$k] // empty' "$1" 2>/dev/null || true
}

# The exit code a runner wrote, with whitespace removed; empty when missing.
exit_code() {  # <file>
  [[ -f "$1" ]] || return 0
  tr -d '[:space:]' <"$1"
}

classify() {  # <evidence-dir>
  local dir="$1"
  if [[ ! -d "$dir" ]]; then
    echo "classify: not a directory: $dir" >&2
    return 2
  fi

  local run_id image_digest commit
  run_id="$(env_value "$dir/run.env" RUN_ID)"
  image_digest="$(env_value "$dir/run.env" IMAGE_DIGEST)"
  commit="$(env_value "$dir/run.env" COMMIT)"

  local inv_file="$dir/inventory.txt" inv_last=""
  if [[ -f "$inv_file" ]]; then
    inv_last="$(last_line "$inv_file")"
  fi

  # First match wins.
  local failure_class="" failing_phase=""
  if phase_failed "$dir" provision; then
    failure_class=terraform
    failing_phase=provision
  elif phase_failed "$dir" destroy; then
    failure_class=terraform
    failing_phase=destroy
  elif phase_failed "$dir" inventory || [[ ! -f "$inv_file" || "$inv_last" != "clean" ]]; then
    failure_class=cleanup
    failing_phase=inventory
  fi

  local mode rep rc fp
  if [[ -z "$failure_class" ]]; then
    for mode in functional performance; do
      rep="$dir/$mode/report.json"
      fp="$(json_string "$rep" failing_phase)"
      if [[ -n "$fp" ]]; then
        failure_class=product
        failing_phase="$fp"
        break
      fi
    done
  fi

  if [[ -z "$failure_class" ]]; then
    for mode in functional performance; do
      rep="$dir/$mode/report.json"
      rc="$(exit_code "$dir/$mode/exit-code")"
      if [[ ! -f "$rep" && -n "$rc" && "$rc" != 0 ]]; then
        failure_class=load_generator
        failing_phase="$mode"
        break
      fi
      if [[ "$mode" == performance && -f "$rep" ]] && jq -e '.load_achieved == 0' "$rep" >/dev/null 2>&1; then
        failure_class=load_generator
        failing_phase=performance
        break
      fi
    done
  fi

  if [[ -z "$failure_class" ]]; then
    local f
    for f in "$dir/evidence/events.txt" "$dir/evidence/lumen.log" "$dir/evidence/metrics.txt"; do
      if [[ ! -f "$f" ]]; then
        failure_class=evidence
        failing_phase=evidence
        break
      fi
    done
  fi

  # A runner report that is not JSON is a broken bundle, not a pass.
  if [[ -z "$failure_class" ]]; then
    for mode in functional performance; do
      rep="$dir/$mode/report.json"
      if [[ -f "$rep" ]] && ! jq -e . "$rep" >/dev/null 2>&1; then
        failure_class=evidence
        failing_phase=evidence
        break
      fi
    done
  fi

  local result summary
  if [[ -z "$failure_class" && "$inv_last" == "clean" ]]; then
    result=passed
    summary=passed
  else
    result=failed
    summary="failed: $failure_class in $failing_phase"
  fi

  jq -n \
    --arg run_id "$run_id" \
    --arg image_digest "$image_digest" \
    --arg commit "$commit" \
    --arg result "$result" \
    --arg failure_class "$failure_class" \
    --arg failing_phase "$failing_phase" \
    --arg summary "$summary" \
    '{
      run_id: $run_id,
      image_digest: $image_digest,
      commit: $commit,
      result: $result,
      failure_class: (if $failure_class == "" then null else $failure_class end),
      failing_phase: (if $failing_phase == "" then null else $failing_phase end),
      summary: $summary
    }' >"$dir/report.json"
}

UNCERTAIN=0
LEFTOVER=0

# Lists one kind with the owner filter. A failed or non-array list is uncertain;
# each name in the list is a leftover.
list_kind() {  # <kind> <gcloud args...>
  local kind="$1" out names name
  shift
  local project="$INV_PROJECT" owner="$INV_OWNER"
  if ! out="$(gcloud "$@" --project "$project" --filter "labels.lumen-owner=$owner" --format json 2>/dev/null)" \
    || ! jq -e 'type == "array"' <<<"$out" >/dev/null 2>&1; then
    UNCERTAIN=1
    return 0
  fi
  names="$(jq -r '.[].name' <<<"$out")"
  while IFS= read -r name; do
    [[ -n "$name" ]] || continue
    echo "leftover $kind $name"
    LEFTOVER=1
  done <<<"$names"
}

inventory() {  # <project> <run-id>
  local hash
  hash="$(printf '%s' "$2" | sha256sum | cut -c1-10)"
  INV_PROJECT="$1"
  INV_OWNER="lumen-acceptance-$hash"
  UNCERTAIN=0
  LEFTOVER=0

  list_kind cluster container clusters list
  list_kind disk compute disks list
  list_kind address compute addresses list
  list_kind forwarding-rule compute forwarding-rules list
  list_kind instance compute instances list

  if [[ "$UNCERTAIN" == 1 ]]; then
    echo uncertain
    return 1
  fi
  if [[ "$LEFTOVER" == 1 ]]; then
    return 1
  fi
  echo clean
}

main() {
  case "${1:-}" in
    classify)
      [[ $# -eq 2 ]] || { usage; return 2; }
      classify "$2"
      ;;
    inventory)
      [[ $# -eq 3 ]] || { usage; return 2; }
      inventory "$2" "$3"
      ;;
    *)
      usage
      return 2
      ;;
  esac
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
fi
