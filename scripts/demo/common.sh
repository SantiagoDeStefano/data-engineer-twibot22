# Shared settings for the demo scripts (sourced, not run).
NS=bigdata
TRINO_DEPLOY=data-engineer-twibot22-trino-coordinator
PY=${PYTHON:-python}
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)

airflow() {  # run an airflow CLI command inside the cluster
  kubectl exec -n "$NS" deploy/airflow-dag-processor -c dag-processor -- airflow "$@"
}

trino_sql() {  # run SQL in Trino, print a table
  kubectl exec -n "$NS" deploy/"$TRINO_DEPLOY" -- trino --output-format ALIGNED --execute "$1"
}

title() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
