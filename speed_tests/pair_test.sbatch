#!/bin/bash
#SBATCH --account=es_sansa
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=8
#SBATCH --mem-per-cpu=8000
#SBATCH --time=03:00:00
#SBATCH --constraint=EPYC_7742
#SBATCH --output=/cluster/home/%u/Euler_logs/speed_%x_%j.log
# Solve one exported model with the round 2 settings and with one change, in turn on the same node.
# Usage: sbatch --job-name=NAME pair_test.sbatch MODEL_NAME TEST_NAME REPEATS GUROBI_VERSION [solver script arguments]
set -euo pipefail
model_name=$1; test_name=$2; repeats=$3; gurobi_version=$4; shift 4
base=${SPEED_TESTS:-/cluster/scratch/$USER/speed_tests}
export GRB_LICENSE_FILE=/cluster/software/commercial/gurobi/10.0.3/x86_64/gurobi.lic
unset PYTHONPATH
fingerprint=$(cat "$base/models/$model_name/fingerprint.txt")
solve() { local version=$1 result=$2; shift 2
    "$base/venv_grb$version/bin/python" -u "$base/code/speed_tests/solve_exported_model.py" \
        "$base/models/$model_name" "$base/results/$model_name/$test_name/$result" --fingerprint "$fingerprint" "$@"; }
lscpu | grep "Model name"; hostname; date
for repeat in $(seq "$repeats"); do
    solve 10.0.1 "reference_$repeat"
    solve "$gurobi_version" "changed_$repeat" "$@"
done
date
