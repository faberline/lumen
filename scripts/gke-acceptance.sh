#!/usr/bin/env bash
# GKE acceptance controller (#573): provisions the disposable cluster of
# terraform/lumen-acceptance-gke, deploys the exact image by digest, checks the
# pod's image identity, runs the functional and performance modes of
# lumen-acceptance, writes the evidence bundle and always destroys the cluster.
#
#   scripts/gke-acceptance.sh --project-id <id> --region <region> --gke-zone <zone> \
#     --run-id <id> --image ghcr.io/faberline/lumen@sha256:<64 hex> --commit <40 hex> \
#     --evidence-dir <new dir> --confirm-create <cluster> --confirm-destroy <cluster> [--dry-run]
#
# The cluster name is lumen-ac-<first 10 hex of sha256(run id)>; both confirm
# flags must equal it. --dry-run validates the flags, prints the phase plan and
# exits 0 before any cloud command. The script never builds, tags or pushes an image.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"
TF_DIR="$REPO_ROOT/terraform/lumen-acceptance-gke"
PORT=7373
USAGE="usage: $0 --project-id <id> --region <r> --gke-zone <z> --run-id <id> --image <ghcr.io/faberline/lumen@sha256:...> --commit <40 hex> --evidence-dir <new dir> --confirm-create <cluster> --confirm-destroy <cluster> [--dry-run]"
PHASES=(provision credentials deploy identity functional performance evidence destroy inventory)

die() {
  echo "gke-acceptance: $*" >&2
  exit 2
}

fail() {
  echo "gke-acceptance: $*" >&2
  exit 1
}

PROJECT_ID="" REGION="" GKE_ZONE="" RUN_ID="" IMAGE="" COMMIT="" EVIDENCE=""
CONFIRM_CREATE="" CONFIRM_DESTROY="" DRY_RUN=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --project-id | --region | --gke-zone | --run-id | --image | --commit | --evidence-dir | --confirm-create | --confirm-destroy)
      [[ $# -ge 2 && -n "$2" ]] || die "missing value for $1; $USAGE"
      case "$1" in
        --project-id) PROJECT_ID="$2" ;;
        --region) REGION="$2" ;;
        --gke-zone) GKE_ZONE="$2" ;;
        --run-id) RUN_ID="$2" ;;
        --image) IMAGE="$2" ;;
        --commit) COMMIT="$2" ;;
        --evidence-dir) EVIDENCE="$2" ;;
        --confirm-create) CONFIRM_CREATE="$2" ;;
        --confirm-destroy) CONFIRM_DESTROY="$2" ;;
      esac
      shift 2
      ;;
    *)
      die "unknown argument: $1; $USAGE"
      ;;
  esac
done

for var in PROJECT_ID REGION GKE_ZONE RUN_ID IMAGE COMMIT EVIDENCE CONFIRM_CREATE CONFIRM_DESTROY; do
  [[ -n "${!var}" ]] || die "a required flag is missing ($var); $USAGE"
done

# Validation, before any cloud command.
[[ "$IMAGE" =~ ^ghcr\.io/faberline/lumen@sha256:[0-9a-f]{64}$ ]] \
  || die "--image must be ghcr.io/faberline/lumen@sha256:<64 hex>; a tag is refused"
[[ "$COMMIT" =~ ^[0-9a-f]{40}$ ]] || die "--commit must be 40 lowercase hex digits"
[[ ! -e "$EVIDENCE" ]] || die "--evidence-dir must not exist yet: $EVIDENCE"
CLUSTER="lumen-ac-$(printf '%s' "$RUN_ID" | sha256sum | cut -c1-10)"
[[ "$CONFIRM_CREATE" == "$CLUSTER" ]] || die "--confirm-create must be $CLUSTER"
[[ "$CONFIRM_DESTROY" == "$CLUSTER" ]] || die "--confirm-destroy must be $CLUSTER"
DIGEST="${IMAGE#*@}"

if [[ "$DRY_RUN" == 1 ]]; then
  n=1
  for name in "${PHASES[@]}"; do
    echo "plan $n $name"
    n=$((n + 1))
  done
  echo "dry run: no cloud command was run"
  exit 0
fi

for tool in terraform gcloud kubectl kustomize jq cargo curl; do
  command -v "$tool" >/dev/null || die "missing tool: $tool"
done

TF_VARS=(-var "project_id=$PROJECT_ID" -var "region=$REGION" -var "gke_zone=$GKE_ZONE" -var "run_id=$RUN_ID")

mkdir -p "$EVIDENCE"
EVIDENCE="$(cd "$EVIDENCE" && pwd -P)"
printf 'RUN_ID=%s\nIMAGE_DIGEST=%s\nCOMMIT=%s\n' "$RUN_ID" "$DIGEST" "$COMMIT" >"$EVIDENCE/run.env"
RUN_DIR="$(mktemp -d)"
export KUBECONFIG="$RUN_DIR/kubeconfig"
export TF_DATA_DIR="$RUN_DIR/tf-data"
STATE="$RUN_DIR/terraform.tfstate"
PROVISIONED=0
DESTROYED=0
PF_PID=""
RUNNER_RC=0
PHASE_RC=0
CURRENT_PHASE=""
CURRENT_LOG=""

# Always runs on exit. A phase that stopped the script is recorded as failed;
# destroy runs once when the cluster was provisioned, whatever failed before.
cleanup() {
  local rc=$?
  set +e
  trap - EXIT
  if [[ -n "$CURRENT_PHASE" ]]; then
    echo "phase $CURRENT_PHASE failed" | tee -a "$CURRENT_LOG"
  fi
  if [[ "$PROVISIONED" == 1 && "$DESTROYED" == 0 ]]; then
    CURRENT_PHASE="destroy"
    CURRENT_LOG="$EVIDENCE/phase-8-destroy.log"
    if do_destroy >"$CURRENT_LOG" 2>&1; then
      echo "phase destroy ok" | tee -a "$CURRENT_LOG"
    else
      echo "phase destroy failed" | tee -a "$CURRENT_LOG"
      rc=1
    fi
  fi
  if [[ "$PROVISIONED" == 1 ]]; then
    CURRENT_PHASE="inventory"
    CURRENT_LOG="$EVIDENCE/phase-9-inventory.log"
    if do_inventory >"$CURRENT_LOG" 2>&1; then
      echo "phase inventory ok" | tee -a "$CURRENT_LOG"
    else
      echo "phase inventory failed" | tee -a "$CURRENT_LOG"
      rc=1
    fi
    CURRENT_PHASE=""
  fi
  if [[ -d "$EVIDENCE" ]]; then
    bash "$SCRIPT_DIR/gke-acceptance-report.sh" classify "$EVIDENCE" || rc=1
    for log in "$EVIDENCE"/phase-*.log; do
      tail -n 1 "$log"
    done
    echo "evidence: $EVIDENCE"
    # Only a passed report passes; a missing or unreadable report fails the run.
    if [[ "$(jq -r .result "$EVIDENCE/report.json" 2>/dev/null)" != "passed" ]]; then
      rc=1
    fi
  fi
  if [[ -n "$PF_PID" ]]; then
    kill "$PF_PID" 2>/dev/null
  fi
  rm -rf "$RUN_DIR"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Runs one phase; the function's output goes to its log, and errexit stops the
# script on a failure (cleanup then runs destroy).
run_phase() {  # <number> <name> <function>
  CURRENT_PHASE="$2"
  CURRENT_LOG="$EVIDENCE/phase-$1-$2.log"
  "$3" >"$CURRENT_LOG" 2>&1
  echo "phase $2 ok" | tee -a "$CURRENT_LOG"
  CURRENT_PHASE=""
}

# Runs a runner phase. A runner failure is kept in RUNNER_RC, so the script
# still writes the evidence and destroys the cluster.
run_runner() {  # <number> <name> <function>
  CURRENT_PHASE="$2"
  CURRENT_LOG="$EVIDENCE/phase-$1-$2.log"
  PHASE_RC=0
  "$3" >"$CURRENT_LOG" 2>&1
  if [[ "$PHASE_RC" == 0 ]]; then
    echo "phase $2 ok" | tee -a "$CURRENT_LOG"
  else
    echo "phase $2 failed" | tee -a "$CURRENT_LOG"
    [[ "$RUNNER_RC" != 0 ]] || RUNNER_RC="$PHASE_RC"
  fi
  CURRENT_PHASE=""
}

do_provision() {
  PROVISIONED=1
  terraform -chdir="$TF_DIR" init -input=false
  terraform -chdir="$TF_DIR" plan -input=false -out="$RUN_DIR/tfplan" -state="$STATE" "${TF_VARS[@]}"
  terraform -chdir="$TF_DIR" apply -input=false -state="$STATE" "$RUN_DIR/tfplan"
}

do_credentials() {
  gcloud container clusters get-credentials "$CLUSTER" --zone "$GKE_ZONE" --project "$PROJECT_ID"
}

do_deploy() {
  cp -R "$REPO_ROOT/k8s" "$RUN_DIR/k8s"
  local overlay="$RUN_DIR/k8s/overlays/kind-acceptance"
  (cd "$overlay" && kustomize edit set image "ghcr.io/faberline/lumen=$IMAGE")
  cat >"$overlay/resources-patch.yaml" <<'YAML'
apiVersion: apps/v1
kind: Deployment
metadata:
  name: lumen
spec:
  template:
    spec:
      containers:
        - name: lumen
          resources:
            requests:
              cpu: 2500m
              memory: 16Gi
            limits:
              cpu: 2500m
              memory: 16Gi
YAML
  (cd "$overlay" && kustomize edit add patch --path resources-patch.yaml --kind Deployment --name lumen)
  kubectl apply -k "$overlay"
  kubectl -n lumen rollout status deployment/lumen --timeout=600s
}

pod_image_id() {
  kubectl -n lumen get pod -l app=lumen,role=server -o jsonpath='{.items[0].status.containerStatuses[0].imageID}'
}

do_identity() {
  local image_id
  image_id="$(pod_image_id)"
  printf '%s\n' "$image_id" >"$EVIDENCE/identity-before.txt"
  [[ "$image_id" == *"${DIGEST#sha256:}"* ]] || fail "pod image identity does not contain $DIGEST: $image_id"
}

# Starts the port-forward in the background; its output goes to a file.
start_forward() {
  nohup kubectl -n lumen port-forward svc/lumen "$PORT:7373" >"$EVIDENCE/port-forward.log" 2>&1 </dev/null &
  PF_PID=$!
  sleep 2
}

do_functional() {
  start_forward
  mkdir -p "$EVIDENCE/functional"
  PHASE_RC=0
  (cd "$REPO_ROOT" && cargo run -p lumen --features acceptance --bin lumen-acceptance -- functional \
    --endpoint "http://127.0.0.1:$PORT" \
    --artifact-dir "$EVIDENCE/functional" \
    --cpu-limit 2.5 --memory-limit 16GiB \
    --environment gke-acceptance \
    --image-digest "$DIGEST" \
    --commit "$COMMIT") || PHASE_RC=$?
  printf '%s\n' "$PHASE_RC" >"$EVIDENCE/functional/exit-code"
}

do_performance() {
  mkdir -p "$EVIDENCE/performance"
  PHASE_RC=0
  (cd "$REPO_ROOT" && timeout 2400 cargo run -p lumen --features acceptance --bin lumen-acceptance -- performance \
    --endpoint "http://127.0.0.1:$PORT" \
    --artifact-dir "$EVIDENCE/performance" \
    --cpu-limit 2.5 --memory-limit 16GiB \
    --environment gke-acceptance \
    --image-digest "$DIGEST" \
    --commit "$COMMIT") || PHASE_RC=$?
  printf '%s\n' "$PHASE_RC" >"$EVIDENCE/performance/exit-code"
  pod_image_id >"$EVIDENCE/identity-after.txt"
  if [[ "$(cat "$EVIDENCE/identity-after.txt")" == "$(cat "$EVIDENCE/identity-before.txt")" ]]; then
    echo "identity unchanged"
  else
    echo "identity changed"
    [[ "$PHASE_RC" != 0 ]] || PHASE_RC=1
  fi
}

do_evidence() {
  local dir="$EVIDENCE/evidence"
  mkdir -p "$dir"
  kubectl get events -A >"$dir/events.txt"
  kubectl -n lumen logs deployment/lumen --tail=-1 >"$dir/lumen.log"
  kubectl -n lumen top pod >"$dir/resources.txt" 2>&1 || true
  curl -fsS "http://127.0.0.1:$PORT/metrics" | grep -E 'lumen_segment_checkpoint_completed_total|merge' >"$dir/metrics.txt" || true
  kubectl -n lumen exec deployment/lumen -- df -h /var/lib/lumen/data >"$dir/disk.txt" 2>&1 || true
  jq '.phases[] | select(.name == "restart_persistence")' "$EVIDENCE/functional/report.json" >"$dir/restart-timing.txt" 2>&1 || true
}

do_destroy() {
  DESTROYED=1
  terraform -chdir="$TF_DIR" destroy -input=false -auto-approve -state="$STATE" "${TF_VARS[@]}"
}

# Lists the run-scoped resources that are left in the project after destroy.
do_inventory() {
  bash "$SCRIPT_DIR/gke-acceptance-report.sh" inventory "$PROJECT_ID" "$RUN_ID" | tee "$EVIDENCE/inventory.txt"
}

run_phase 1 provision do_provision
run_phase 2 credentials do_credentials
run_phase 3 deploy do_deploy
run_phase 4 identity do_identity
run_runner 5 functional do_functional
run_runner 6 performance do_performance
run_phase 7 evidence do_evidence
[[ "$RUNNER_RC" == 0 ]] || fail "runner failed (exit $RUNNER_RC); see $EVIDENCE"
run_phase 8 destroy do_destroy
