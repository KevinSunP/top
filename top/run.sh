#!/usr/bin/env bash
set -euo pipefail
root=$(cd -- "$(dirname -- "$0")" && pwd)
bin=$root/build

usage() {
    cat <<'USAGE'
./run.sh cpu|host PROFILE [--set KEY=VALUE ...]
./run.sh dpu [EAL_OPTIONS] -- PROFILE [--set KEY=VALUE ...]
./run.sh alpha native|tcp host|mapper|sink ROLE_PROFILE
./run.sh benchmark|benchmark_mt|benchmark_sweep|benchmark_sweep_mr [ARGS]
./run.sh transport_benchmark|rnet_benchmark [ARGS]
./run.sh collective PROFILE RANK FIRST_EPOCH ROUNDS INPUT OUTPUT_PREFIX
./run.sh collective-worker PROFILE RANK FIRST_EPOCH ROUNDS
mpirun [MPI_OPTIONS] ./run.sh mpi-allreduce PROFILE INPUT_PREFIX OUTPUT_PREFIX
./run.sh spark spark|rdma|ucx|top [SPARK_SUBMIT_OPTIONS] -- WORKLOAD [ARGS]

Spark workloads
  reduce|distinct|sort|filter ENTRIES MAPPERS REDUCERS KEYS DISTRIBUTION SKEW SEED RESULT
  optimized reduce|distinct|sort ENTRIES MAPPERS REDUCERS KEYS DISTRIBUTION SKEW SEED RESULT
  topk|skyline|semijoin ENTRIES MAPPERS REDUCERS KEYS SEED RESULT
  application NAME SOURCE NEW_OUTPUT_DIRECTORY [CLICKBENCH_COPIES]
  collective PROFILE INPUT_PREFIX OUTPUT_PREFIX FIRST_EPOCH ROUNDS
  wordcount-prepared DATASET RESULT
  clickbench-prepared DATASET QUERY COPIES RESULT
  analytics-prepared DATASET RESULT

Application inputs
  wordcount                               UTF-8 text
  clickbench_pageviews, clickbench_user_hits, clickbench_unique_users   hits Parquet
  tpch_q13, tpch_q18                      directory of dbgen .tbl tables
  tpch_q4, tpch_q12                       directory of orders and lineitem Parquet files
  h2o_q1, h2o_q2                          H2O group-by CSV
  tlc_pickup_hour, tlc_od_hour            TLC Parquet file or directory

Spark environment
  SPARK_HOME, TOP_PYTHON, TOP_EXECUTOR_BUILD
  rdma|ucx: TOP_BACKEND_JAR, TOP_LIBRARY_PATH
  top: TOP_HOSTS, TOP_DPU_SSH (ordered comma-separated lists), TOP_CONFIG, TOP_DPU_CONFIG
  optional: TOP_HOST_SSH, TOP_DPU_ROOT, TOP_DPU_EAL, TOP_DPU_PREFIX, TOP_TIMEOUT
  collective: TOP_HOSTS, one executor per rank with 32 / ranks cores
Filter: spark.top.filter.field, spark.top.filter.min, spark.top.filter.max
Top-k: spark.top.topk.k
Semi-join: spark.top.semijoin.buildPath, spark.top.semijoin.buildDigest
Parquet readers: NumPy, PyArrow; TPC-H Q4/Q12 also use DuckDB.
USAGE
}
fail() { echo "$*" >&2; exit 2; }
case "${1:-}" in
    -h|--help) usage; exit 0 ;;
    cpu|host|dpu) role=$1; shift; exec "$bin/top_$role" "$@" ;;
    collective) shift; exec "$bin/top_collective" "$@" ;;
    collective-worker) shift; exec "$bin/top_collective_worker" "$@" ;;
    mpi-allreduce) shift; exec "$bin/mpi_allreduce" "$@" ;;
    benchmark|benchmark_mt|benchmark_sweep|benchmark_sweep_mr|transport_benchmark|rnet_benchmark)
        bench=$1; shift; exec "$bin/$bench" "$@" ;;
    alpha)
        [[ $# == 4 ]] || fail 'Expected: alpha native|tcp host|mapper|sink ROLE_PROFILE'
        case "$2" in native|tcp) ;; *) fail 'Unknown alpha transport';; esac
        case "$3" in
            host) exec "$bin/alpha-$2-host" "$4" ;;
            mapper|sink) exec "$bin/alpha-$2-dpu" --role "$3" "$4" ;;
            *) fail 'Unknown alpha role' ;;
        esac ;;
    spark) shift ;;
    *) usage >&2; exit 2 ;;
esac

: "${SPARK_HOME:?Set SPARK_HOME to the Spark installation}"
backend=${1:?Expected spark, rdma, ucx or top}
shift
options=()
while [[ $# -gt 0 && $1 != -- ]]; do
    options+=("$1"); shift
done
[[ $# -ge 2 ]] || fail 'Expected -- WORKLOAD [ARGS]'
shift
workload=$1
shift
package=org.apache.spark.shuffle.top
case "$workload" in
    reduce|distinct|sort) class=top.spark.Workloads; set -- "$workload" "$@" ;;
    optimized) class=top.spark.optimized.Workloads ;;
    filter) class=$package.FilterWorkload; set -- "$workload" "$@" ;;
    topk|skyline|semijoin) class=$package.QueryWorkload; set -- "$workload" "$@" ;;
    application) class=$package.ApplicationJob ;;
    collective)
        [[ $backend == spark ]] || fail 'The collective uses the Spark backend with its own JNI transport'
        : "${TOP_HOSTS:?Set the ordered executor addresses}"
        IFS=, read -r -a hosts <<< "$TOP_HOSTS"
        ranks=${#hosts[@]}
        (( ranks > 0 && 32 % ranks == 0 )) || fail 'The rank count must divide 32'
        options+=(--conf "spark.top.hosts=$TOP_HOSTS" --executor-cores "$((32 / ranks))" --total-executor-cores 32)
        class=$package.CollectiveWorkload ;;
    wordcount-prepared) class=$package.WordCount ;;
    clickbench-prepared) class=$package.ClickBench ;;
    analytics-prepared) class=$package.Analytics ;;
    *) fail "Unknown Spark workload: $workload" ;;
esac

jar=$bin/top.jar
executor_build=${TOP_EXECUTOR_BUILD:-$bin}
driver_cp=$jar
executor_cp=$executor_build/top.jar
case "$backend" in
    spark) manager=sort ;;
    top) manager=$package.TopShuffleManager
         : "${TOP_HOSTS:?Set the executor addresses}" "${TOP_CONFIG:?Set the host profile}"
         : "${TOP_DPU_SSH:?Set the DPU destinations}" "${TOP_DPU_CONFIG:?Set the DPU profile}" ;;
    rdma|ucx)
        : "${TOP_BACKEND_JAR:?Set the backend jar path on all Spark hosts}"
        driver_cp=$driver_cp:$TOP_BACKEND_JAR
        executor_cp=$executor_cp:$TOP_BACKEND_JAR
        if [[ $backend == rdma ]]; then manager=org.apache.spark.shuffle.rdma.RdmaShuffleManager
        else manager=org.apache.spark.shuffle.UcxShuffleManager; fi ;;
    *) fail "Unknown Spark backend: $backend" ;;
esac
submit=("$SPARK_HOME/bin/spark-submit" --driver-class-path "$driver_cp"
    --conf "spark.executor.extraClassPath=$executor_cp"
    --conf "spark.driver.extraLibraryPath=$bin${TOP_LIBRARY_PATH:+:$TOP_LIBRARY_PATH}"
    --conf "spark.executor.extraLibraryPath=$executor_build${TOP_LIBRARY_PATH:+:$TOP_LIBRARY_PATH}"
    --conf "spark.shuffle.manager=$manager"
    --conf "spark.top.sourceTool=$root/application/source.py"
    "${options[@]}" --class "$class" "$jar" "$@")
if [[ $backend == top ]]; then
    exec python3 "$root/spark/session.py" "${submit[@]}"
fi
exec "${submit[@]}"
