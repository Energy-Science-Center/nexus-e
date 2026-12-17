#!/bin/bash
# Repeat the promising four-week solver tests; needs the model that 4weeks_export wrote.
set -euo pipefail
cd "$(dirname "$0")"
pair() { local name=$1 resources=$2; shift 2
  for round in second third; do
    sbatch --parsable --time=04:00:00 $resources --job-name=4weeks_${name}_$round pair_test.sbatch short_4weeks ${name}_$round 1 "$@"
  done; }
pair threads16 "--cpus-per-task=16 --mem-per-cpu=4000" 10.0.1 --set Threads=16
pair threads32 "--cpus-per-task=32 --mem-per-cpu=2000" 10.0.1 --set Threads=32
pair gurobi13  "" 13.0.3
pair gurobi14  "" 14.0.0
pair rescaled  "" 10.0.1 --rescale
