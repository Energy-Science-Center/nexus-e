#!/bin/bash
# Submit the full-year speed tests chosen after the short round of 17 December 2026.
# Usage: bash submit_full_tests.sh DATABASE_2050
set -euo pipefail
cd "$(dirname "$0")"
submit() { sbatch --parsable --kill-on-invalid-dep=yes "$@"; }
enc=${1:?the 2050 study database is missing}

week=$(submit --time=01:30:00 --mem-per-cpu=8000 --job-name=1week_package build_test.sbatch package base_3_26_pub short_1week_package)
submit --dependency=afterok:$week --time=24:00:00 --job-name=full_package build_test.sbatch package $enc speed_full_package

submit --time=04:00:00 --job-name=build_dict build_test.sbatch dict $enc speed_build_dict
model=$(submit --time=04:00:00 --job-name=build_all build_test.sbatch all $enc speed_build_all)
pv_model=$(submit --time=04:00:00 --job-name=build_pv build_test.sbatch all base_3_26_pub speed_build_pv)

# 0x0fccb5f6 is the fingerprint in the log of round 2 job 24561014: the test model must be exactly that model.
solve() { local name=$1 gurobi=$2 resources=$3; shift 3
  submit --dependency=afterok:$model --time=24:00:00 $resources --job-name=$name solve_test.sbatch $gurobi hl50_e250_zb_enc_all 0x0fccb5f6 $name "$@"; }
solve s_reference          10.0.1 ""
solve s_rescaled           10.0.1 "" --rescale
solve s_threads16          10.0.1 "--cpus-per-task=16 --mem-per-cpu=12500" --set Threads=16
solve s_threads16_rescaled 10.0.1 "--cpus-per-task=16 --mem-per-cpu=12500" --set Threads=16 --rescale
solve s_gurobi13           13.0.3 ""
solve s_gurobi14           14.0.0 ""

solve_pv() { local name=$1; shift
  submit --dependency=afterok:$pv_model --time=24:00:00 --job-name=$name solve_test.sbatch 10.0.1 fy_2040_pv exported $name "$@"; }
solve_pv pv_tol4          --set BarConvTol=1e-4
solve_pv pv_tol6          --set BarConvTol=1e-6
solve_pv pv_tol8          --set BarConvTol=1e-8
solve_pv pv_tol6_rescaled --set BarConvTol=1e-6 --rescale
