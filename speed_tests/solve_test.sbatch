#!/bin/bash
#SBATCH --account=es_sansa
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=8
#SBATCH --mem-per-cpu=25000
#SBATCH --time=24:00:00
#SBATCH --constraint=EPYC_7742
#SBATCH --output=/cluster/home/%u/Euler_logs/speed_%x_%j.log
# One solver setting on one exported model. All tests use the same CPU type, so that their seconds compare.
# FINGERPRINT is the expected Gurobi model fingerprint, or the word exported for the one written with the model.
# Usage: sbatch --job-name=NAME solve_test.sbatch GUROBI_VERSION MODEL_NAME FINGERPRINT NAME [solver script arguments]
set -euo pipefail
gurobi_version=$1; model_name=$2; fingerprint=$3; test_name=$4; shift 4
base=/cluster/scratch/$USER/speed_tests
export GRB_LICENSE_FILE=/cluster/software/commercial/gurobi/10.0.3/x86_64/gurobi.lic
unset PYTHONPATH
if [[ "$fingerprint" == exported ]]; then fingerprint=$(cat "$base/models/$model_name/fingerprint.txt"); fi
lscpu | grep "Model name"; hostname; date
"$base/venv_grb$gurobi_version/bin/python" -u "$base/code/speed_tests/solve_exported_model.py" \
    "$base/models/$model_name" "$base/results/$model_name/$test_name" --fingerprint "$fingerprint" "$@"
date
