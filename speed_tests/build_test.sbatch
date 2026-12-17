#!/bin/bash
#SBATCH --account=es_sansa
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=8
#SBATCH --mem-per-cpu=46875
#SBATCH --time=12:00:00
#SBATCH --tmp=10G
#SBATCH --constraint=EPYC_7742
#SBATCH --output=/cluster/home/%u/Euler_logs/speed_%x_%j.log
# One CentIv run from one variant of the test code. Writes only to scratch: the playlists have no postprocess module.
# Usage: sbatch --job-name=NAME build_test.sbatch CODE_VARIANT DATABASE PLAYLIST [GUROBI_VERSION]
set -euo pipefail
variant=$1; database=$2; playlist=$3; gurobi_version=${4:-}
base=/cluster/scratch/$USER/speed_tests
run=$base/runs/${SLURM_JOB_NAME}_${SLURM_JOB_ID}
lscpu | grep "Model name"; hostname; date
mkdir -p "$run"
rsync -a "$base/variants/$variant/" "$run/"
trap 'rm -f "$run/config.toml"' EXIT
cp "$HOME/repos/nexus-e_open-source/integration-dach/config.toml" "$run/config.toml"
cd "$run"
export UV_PROJECT_ENVIRONMENT="$TMPDIR/venv" UV_LINK_MODE=copy PYTHONUNBUFFERED=1
uv sync --quiet --offline --extra matlab
if [[ -n "$gurobi_version" ]]; then
    uv pip install --quiet --offline --python "$TMPDIR/venv/bin/python" "gurobipy==$gurobi_version"
fi
uv run --no-sync nexus-e config --file config.toml --data_context name "$database"
uv run --no-sync nexus-e config --file config.toml --modules playlist_name "$playlist"
uv run --no-sync nexus-e config --file config.toml --modules-commons output_name "$playlist"
uv run --no-sync nexus-e config --file config.toml --modules-commons results_path "$playlist"
date; echo "model run starts"
uv run --no-sync nexus-e run
date; echo "model run ends"
grep -E "ERROR" nexus-e.log && exit 1
exit 0
