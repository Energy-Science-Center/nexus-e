#!/bin/bash
# Submit the solver tests on 13 weeks of 2040: between the four-week tests and a full year, and short enough for the 4-hour queue.
set -euo pipefail
cd "$(dirname "$0")"
submit() { sbatch --parsable --kill-on-invalid-dep=yes --time=04:00:00 "$@"; }
model=$(submit --mem-per-cpu=12000 --job-name=3months_export build_test.sbatch all base_3_26_pub short_3months_export)
duo() { local name=$1 resources=$2; shift 2
  for round in first second; do
    submit --dependency=afterok:$model $resources --job-name=3months_${name}_$round duo_test.sbatch short_3months ${name}_$round "$@"
  done; }
duo rescaled           "" 10.0.1 --rescale
duo threads16          "--cpus-per-task=24 --mem-per-cpu=7000" 10.0.1 --set Threads=16
duo threads16_rescaled "--cpus-per-task=24 --mem-per-cpu=7000" 10.0.1 --set Threads=16 --rescale
duo gurobi13           "" 13.0.3
duo gurobi14           "" 14.0.0
