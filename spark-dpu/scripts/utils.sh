#!bin/bash

# Usage : 
#   scrp_path=$(cd `dirname $0`; pwd)
#   . ${scrp_path}/utils.sh

if [ ${__UTILS_SH__} ]; then
    exit 0
fi
__UTILS_SH__=1

################################################################

color_black="\033[1;30m"
color_red="\033[1;31m"
color_green="\033[1;32m"
color_yellow="\033[1;33m"
color_blue="\033[1;34m"
color_purple="\033[1;35m"
color_skyblue="\033[1;36m"
color_white="\033[1;37m"
color_reset="\033[0m"
echo_back() {
    cmdLog=${1}
    printf "[${color_green}EXEC${color_reset}] ${cmdLog}\n"
    eval ${cmdLog}
}
echo_info() {
    cmdLog=${1}
    printf "[${color_green}INFO${color_reset}] ${cmdLog}\n"
}
echo_warn() {
    cmdLog=${1}
    printf "[${color_yellow}WARN${color_reset}] ${cmdLog}\n"
}
echo_erro() {
    cmdLog=${1}
    printf "[${color_red}ERRO${color_reset}] ${cmdLog}\n"
}

stop_cmd() {
    cmdName=${1}
    echo_info "find ${cmdName} and terminate"
    for pid in `pgrep -f ${cmdName}`; do
        echo_back "sudo kill -15 $pid"
    done
}

contains() {
    local value=${1}
    for ((i=2;i <= $#;i++)) {
        if [ "${!i}" == "${value}" ]; then
            echo "y"
            return 0
        fi
    }
    echo "n"
    return 1
}
################################################################

username=`whoami`
# scrp_path=$(cd `dirname $0`; pwd)
if [ ${scrp_path} ]; then
    proj_path=$(cd ${scrp_path}; cd ..; pwd)
else
    proj_path=$(cd `dirname $0`; cd ..; pwd)
fi
# echo_info "Project path: ${proj_path}"
# echo_info "Build path${build_path}"

# local subdirectories
dpu_path=${proj_path}/SparkDPU
dpu_agent_path=${proj_path}/SparkDPU_with_agent
dpu_tpch_path=${proj_path}/SparkDPUTPCH
base_path=${proj_path}/SparkBase
app_path=${proj_path}/SparkApps
# local SPARK_HOME
SPARK_HOME=/usr/local/spark
# project path on remote hosts
remote_proj_path=/home/sjq/spark-dpu/
# target path on remote hosts
remote_tar_path=/home/sjq/target
# JAVA_HOME on remote hosts
remote_java_home=/usr/lib/jvm/java-8-openjdk-amd64/
# subnet address on remote hosts
remote_net="192.168.201"
# host prefix on remote hosts
host_prefix="pkuDPUHost"
# dpu address from its remote host
dpu_from_host="ubuntu@192.168.100.2"
# project path on dpus
dpu_proj_path=/home/ubuntu/code/spark-dpu/
# target path on dpus
dpu_tar_path=/home/ubuntu/target
# JAVA_HOME on dpus
dpu_java_home=/usr/local/jdk1.8.0_401/
# Submitted spark task timeout
task_timeout=300

# Edit runtime configurations here!
# worker_ids=(1 2)
# DRIMEM=8G
# EXEMEM=16G
# NUM_MAPPER_PER_WORKER=16
# NUM_REDUCER_PER_WORKER=16
# NUM_KEY=524288
# NUM_KV=33554432

# ReduceByKey Tests

# worker_ids=(1 2)
# DRIMEM=8G
# EXEMEM=16G
# NUM_MAPPER_PER_WORKER=16
# NUM_REDUCER_PER_WORKER=16
# NUM_KEY=262144
# NUM_KV=3932160

# worker_ids=(1 2)
# DRIMEM=8G
# EXEMEM=16G
# NUM_MAPPER_PER_WORKER=16
# NUM_REDUCER_PER_WORKER=16
# NUM_KEY=262144
# NUM_KV=7864320

# Use this
worker_ids=(1 2)
DRIMEM=8G
EXEMEM=16G
NUM_MAPPER_PER_WORKER=16
NUM_REDUCER_PER_WORKER=16
NUM_KEY=524288
NUM_KV=16777216

# worker_ids=(1 2)
# DRIMEM=8G
# EXEMEM=16G
# NUM_MAPPER_PER_WORKER=16
# NUM_REDUCER_PER_WORKER=16
# NUM_KEY=2097152
# NUM_KV=16777216

# Filter Tests

# worker_ids=(1 2)
# DRIMEM=8G
# EXEMEM=16G
# NUM_MAPPER_PER_WORKER=16
# NUM_REDUCER_PER_WORKER=16
# NUM_KEY=524288
# NUM_KV=16777216

# Distinct Tests

# worker_ids=(1 2)
# DRIMEM=8G
# EXEMEM=16G
# NUM_MAPPER_PER_WORKER=16
# NUM_REDUCER_PER_WORKER=16
# NUM_KEY=262144
# NUM_KV=3932160

# Use this
# worker_ids=(1 2)
# DRIMEM=8G
# EXEMEM=16G
# NUM_MAPPER_PER_WORKER=16
# NUM_REDUCER_PER_WORKER=16
# NUM_KEY=524288
# NUM_KV=16777216

# Sort Tests

# worker_ids=(1 2)
# DRIMEM=8G
# EXEMEM=16G
# NUM_MAPPER_PER_WORKER=16
# NUM_REDUCER_PER_WORKER=16
# NUM_KEY=262144
# NUM_KV=1048576

# worker_ids=(1 2)
# DRIMEM=8G
# EXEMEM=16G
# NUM_MAPPER_PER_WORKER=16
# NUM_REDUCER_PER_WORKER=16
# NUM_KEY=1048576
# NUM_KV=2097152

# Use this
# worker_ids=(1 2)
# DRIMEM=8G
# EXEMEM=16G
# NUM_MAPPER_PER_WORKER=16
# NUM_REDUCER_PER_WORKER=16
# NUM_KEY=2147483647
# NUM_KV=2097152

# Toy Test
# worker_ids=(1 2)
# DRIMEM=8G
# EXEMEM=16G
# NUM_MAPPER_PER_WORKER=2
# NUM_REDUCER_PER_WORKER=2
# NUM_KEY=16
# NUM_KV=64

# NOTE: Test @ [NUM_KV : (NUM_REDUCER_PER_WORKER * NUM_WORKER) <= 131070] satisfies default max_write_task 1048576 B (1MB) limit: partition in 1 block
