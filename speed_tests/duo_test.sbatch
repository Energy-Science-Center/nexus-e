#!/bin/bash
#SBATCH --account=es_sansa
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=16
#SBATCH --mem-per-cpu=10000
#SBATCH --time=04:00:00
#SBATCH --constraint=EPYC_7742
#SBATCH --output=/cluster/home/%u/Euler_logs/speed_%x_%j.log
# Solve one exported model with the round 2 settings and with one change, at the same time on the same node.
# Usage: sbatch --job-name=NAME duo_test.sbatch MODEL_NAME TEST_NAME GUROBI_VERSION [solver script arguments]
set -euo pipefail
model_name=$1; test_name=$2; gurobi_version=$3; shift 3
base=${SPEED_TESTS:-/cluster/scratch/$USER/speed_tests}
export GRB_LICENSE_FILE=/cluster/software/commercial/gurobi/10.0.3/x86_64/gurobi.lic
unset PYTHONPATH
fingerprint=$(cat "$base/models/$model_name/fingerprint.txt")
results=$base/results/$model_name/$test_name
mkdir -p "$results"
solve() { local version=$1 result=$2; shift 2
    "$base/venv_grb$version/bin/python" -u "$base/code/speed_tests/solve_exported_model.py" \
        "$base/models/$model_name" "$results/$result" --fingerprint "$fingerprint" "$@" > "$results/$result.log" 2>&1; }
lscpu | grep "Model name"; hostname; date
solve 10.0.1 reference_1 & reference=$!
solve "$gurobi_version" changed_1 "$@" & changed=$!
failed=0
wait $reference || { echo "the reference solve failed"; failed=1; }
wait $changed || { echo "the changed solve failed"; failed=1; }
date
exit $failed
