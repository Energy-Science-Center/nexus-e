#!/bin/bash
# Submit the short speed tests: every change alone, at one week and at four weeks of 2040.
# Usage: submit_short_tests.sh SIZES NAMES, e.g. "1week 4weeks" all, or "1week" "handover export" for only these.
set -euo pipefail
sizes=$1; names=$2
wanted() { [[ "$names" == all || " $names " == *" $1 "* ]]; }
cd "$(dirname "$0")"
base=/cluster/scratch/$USER/speed_tests
submit() { sbatch --parsable --kill-on-invalid-dep=yes "$@"; }
run() { local size=$1 name=$2 variant=$3 playlist=$4; shift 4  # whole model run; "$@" is the Gurobi version, if not 10.0.1
  wanted $name || return 0
  submit --time=$limit --mem-per-cpu=8000 --job-name=${size}_$name build_test.sbatch $variant base_3_26_pub short_${size}_$playlist "$@"; }
pair() { local size=$1 name=$2 resources=$3; shift 3  # needs the model that the export job of this call writes
  wanted $name || return 0
  submit --dependency=afterok:$model --time=$limit $resources --job-name=${size}_$name pair_test.sbatch short_$size $name $repeats "$@"; }

for size in $sizes; do
  if [[ $size == 1week ]]; then limit=01:30:00 repeats=3; else limit=04:00:00 repeats=1; fi
  run $size old        base    plain
  run $size old_again  base    plain
  run $size dict       dict    plain
  run $size rows       rows    plain
  run $size gc         base    gc
  run $size handover   base    handover
  run $size all        all     both
  run $size all_g13    all     both 13.0.3
  UV_CACHE_DIR=$base/uv_cache_py311 run $size all_py311     all_py311 both
  UV_CACHE_DIR=$base/uv_cache_py311 run $size all_py311_g14 all_py311 both 14.0.0
  run $size noexcel    noexcel noexcel

  model=$(run $size export base export)
  pair $size threads16    "--cpus-per-task=16 --mem-per-cpu=4000" 10.0.1 --set Threads=16
  pair $size threads32    "--cpus-per-task=32 --mem-per-cpu=2000" 10.0.1 --set Threads=32
  pair $size gurobi13     "" 13.0.3
  pair $size gurobi14     "" 14.0.0
  pair $size rescaled     "" 10.0.1 --rescale
  pair $size scaleflag2   "" 10.0.1 --set ScaleFlag=2
  pair $size numfocus0    "" 10.0.1 --set NumericFocus=0
  pair $size homog1       "" 10.0.1 --set BarHomogeneous=1
  pair $size presparsify2 "" 10.0.1 --set PreSparsify=2
  pair $size clean        "" 10.0.1 --clean
  pair $size tol4         "" 10.0.1 --set BarConvTol=1e-4
  pair $size tol8         "" 10.0.1 --set BarConvTol=1e-8
done
