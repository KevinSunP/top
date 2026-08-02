#!/bin/bash

scrp_path=$(cd `dirname $0`; pwd)
. ${scrp_path}/utils.sh

################################################################

run_exit_code=0

show_usage() {
    appname=$0
    echo_warn "Usage:"
    echo_warn "  ${appname} [base|rdma|ucx|dpu(nobuild)|dpuagent(nobuild)|dputpch(nobuild)] [reduce]"
    echo_warn "  ${appname} stop"
}

term_agent() {
    echo_info "Terminating Agent..."
    for worker_id in ${worker_ids[@]}
    do
        pid=`ssh ${username}@${remote_net}.${worker_id} "pgrep spark_dma_agent"`
        if [ ! $pid ]; then
            echo_warn "Agent not running on ${remote_net}.${worker_id}"
        else
            echo_back "ssh ${username}@${remote_net}.${worker_id} 'sudo kill -15 ${pid}'"
        fi
        sleep 0.5
    done
    sleep 5
    for worker_id in ${worker_ids[@]}
    do
        pid=`ssh ${username}@${remote_net}.${worker_id} "pgrep spark_dma_agent"`
        if [ ! $pid ]; then
            echo_info "Agent terminated on ${remote_net}.${worker_id}"
        else
            echo_warn "Agent is still running on ${remote_net}.${worker_id}"
            echo_back "ssh ${username}@${remote_net}.${worker_id} 'sudo kill -9 ${pid}'"
            sleep 5
        fi
        sleep 0.5
    done
}

kill_agent() {
    echo_info "Killing Agent..."
    for worker_id in ${worker_ids[@]}
    do
        pid=`ssh ${username}@${remote_net}.${worker_id} "pgrep spark_dma_agent"`
        if [ ! $pid ]; then
            echo_warn "Agent not running on ${remote_net}.${worker_id}"
        else
            echo_back "ssh ${username}@${remote_net}.${worker_id} 'sudo kill -9 ${pid}'"
            sleep 5
        fi
        sleep 0.5
    done
}

term_dpu() {
    echo_info "Terminating DPU..."
    for worker_id in ${worker_ids[@]}
    do
        pid=`ssh ${username}@${remote_net}.${worker_id} "ssh ${dpu_from_host} pgrep spark_dma_dpu"`
        if [ ! $pid ]; then
            echo_warn "DPU not running on ${remote_net}.${worker_id}"
        else
            echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} sudo kill -15 ${pid}'"
        fi
        sleep 0.5
    done
    sleep 5
    for worker_id in ${worker_ids[@]}
    do
        pid=`ssh ${username}@${remote_net}.${worker_id} "ssh ${dpu_from_host} pgrep spark_dma_dpu"`
        if [ ! $pid ]; then
            echo_info "DPU terminated on ${remote_net}.${worker_id}"
        else
            echo_warn "DPU is still running on ${remote_net}.${worker_id}"
            echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} sudo kill -9 ${pid}'"
            sleep 5
        fi
        sleep 0.5
    done
}

kill_dpu() {
    echo_info "Killing DPU..."
    for worker_id in ${worker_ids[@]}
    do
        pid=`ssh ${username}@${remote_net}.${worker_id} "ssh ${dpu_from_host} pgrep spark_dma_dpu"`
        if [ ! $pid ]; then
            echo_warn "DPU not running on ${remote_net}.${worker_id}"
        else
            echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} sudo kill -9 ${pid}'"
            sleep 5
        fi
        sleep 0.5
    done
}

stop_spark() {
    echo_back "${SPARK_HOME}/sbin/stop-all.sh"
}

set_slaves() 
{
    for loop in ${!worker_ids[@]}
    do
        worker_id=${worker_ids[${loop}]}
        if [ $loop -eq 0 ]; then
            echo_back "sudo sh -c 'echo ${remote_net}.${worker_id} > ${SPARK_HOME}/conf/slaves'"
        else
            echo_back "sudo sh -c 'echo ${remote_net}.${worker_id} >> ${SPARK_HOME}/conf/slaves'"
        fi

        echo_back "ssh ${remote_net}.${worker_id} 'echo SPARK_MASTER_HOST=${MASTER}|sudo tee ${SPARK_HOME}/conf/spark-env.sh'"
        echo_back "ssh ${remote_net}.${worker_id} 'echo SPARK_LOCAL_IP=${remote_net}.${worker_id}|sudo tee -a ${SPARK_HOME}/conf/spark-env.sh'"
    done
    # echo_back "cat ${SPARK_HOME}/conf/slaves"
}

clean_debugOutput()
{
    for loop in ${!worker_ids[@]}
    do
        worker_id=${worker_ids[${loop}]}
        echo_back "ssh ${remote_net}.${worker_id} 'sudo rm -rf /home/sjq/target/managerOutput/*.txt;sudo rm -rf /home/sjq/target/ipcOutput/*.txt;sudo rm -rf /home/sjq/target/writeOutput/*.txt;sudo rm -rf /home/sjq/target/readOutput/*.txt;sudo rm -rf /home/sjq/target/fetchOutput/*.txt;'"
    done
}

start_spark() {
    echo_back "${SPARK_HOME}/sbin/start-all.sh"
}

compile_agent() {
    method=$1
    for worker_id in ${worker_ids[@]}
    do
        case $method in
            "dpuagent")
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'cd /home/sjq/spark_dma_agent;bash -l build.sh'"
                ;;
            "dputpch")
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'cd /home/sjq/spark_dma_agent;bash -l build.sh'"
                ;;
            *)
                echo_erro "method name must be dpuagent or dputpch"
                exit 1
                ;;
        esac
        sleep 0.5
    done 
}

compile_dpu() {
    method=$1
    for worker_id in ${worker_ids[@]}
    do
        case $method in
            "dpu")
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} '\"'rm -rf /home/ubuntu/spark_dma_dpu'\"''"
                echo_back "ssh ${remote_net}.${worker_id} 'scp -r /home/sjq/spark_dma_dpu ubuntu@192.168.100.2:~/'"
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} '\"'cd /home/ubuntu/spark_dma_dpu;bash build.sh'\"''"
                # echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} '\"'\
                # export PKG_CONFIG_PATH=$PKG_CONFIG_PATH:\
                # /opt/mellanox/doca/lib/aarch64-linux-gnu/pkgconfig:\
                # /opt/mellanox/flexio/lib/pkgconfig:\
                # /opt/mellanox/grpc/lib/pkgconfig:\
                # /opt/mellanox/dpdk/lib/aarch64-linux-gnu/pkgconfig:\
                # /home/ubuntu/rdma-core/build/lib/pkgconfig;\
                # cd /home/ubuntu/spark_dma_dpu;make clean;make'\"''"
                ;;
            "dpuagent")
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} '\"'rm -rf /home/ubuntu/spark_dma_dpu_with_agent'\"''"
                echo_back "ssh ${remote_net}.${worker_id} 'scp -r /home/sjq/spark_dma_dpu_with_agent ubuntu@192.168.100.2:~/'"
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} '\"'cd /home/ubuntu/spark_dma_dpu_with_agent;bash build.sh'\"''"
                ;;
            "dputpch")
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} '\"'rm -rf /home/ubuntu/spark_dpu_tpch_with_agent'\"''"
                echo_back "ssh ${remote_net}.${worker_id} 'scp -r /home/sjq/spark_dpu_tpch_with_agent ubuntu@192.168.100.2:~/'"
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} '\"'cd /home/ubuntu/spark_dpu_tpch_with_agent;bash build.sh'\"''"
                # echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} '\"'
                # export PKG_CONFIG_PATH=$PKG_CONFIG_PATH:\
                # /opt/mellanox/doca/lib/aarch64-linux-gnu/pkgconfig:\
                # /opt/mellanox/flexio/lib/pkgconfig:\
                # /opt/mellanox/grpc/lib/pkgconfig:\
                # /opt/mellanox/dpdk/lib/aarch64-linux-gnu/pkgconfig:\
                # /home/ubuntu/rdma-core/build/lib/pkgconfig;\
                # cd /home/ubuntu/spark_dpu_tpch;make clean;make'\"''"
                ;;
            *)
                echo_erro "method name must be dpu, dpuagent or dputpch"
                exit 1
                ;;
        esac
        sleep 0.5
    done 
}

start_agent() {
    method=$1
    for worker_id in ${worker_ids[@]}
    do
        case $method in
            "dpuagent")
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'sudo /home/sjq/spark_dma_agent/build/spark_dma_agent -c 1 -- > ${remote_tar_path}/agent_output.txt 2>&1 &'"
                ;;
            "dpuagentnobuild")
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'sudo /home/sjq/spark_dma_agent/build/spark_dma_agent -c 1 -- > ${remote_tar_path}/agent_output.txt 2>&1 &'"
                ;;
            "dputpch")
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'sudo /home/sjq/spark_dma_agent/build/spark_dma_agent > ${remote_tar_path}/agent_output.txt 2>&1 &'"
                ;;
            "dputpchnobuild")
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'sudo /home/sjq/spark_dma_agent/build/spark_dma_agent > ${remote_tar_path}/agent_output.txt 2>&1 &'"
                ;;
            *)
                echo_erro "method name must be dpuagent(nobuild) or dputpch(nobuild)"
                exit 1
                ;;
        esac
        sleep 0.5
    done
    sleep 0.5
    for worker_id in ${worker_ids[@]}
    do
        pid=`ssh ${username}@${remote_net}.${worker_id} "pgrep spark_dma_agent"`
        if [ ! $pid ]; then
            echo_warn "Agent not running on ${remote_net}.${worker_id}"
        fi
        sleep 0.5
    done
}

start_dpu() {
    method=$1
    for worker_id in ${worker_ids[@]}
    do
        case $method in
            "dpu")
                # echo_back "ssh ${username}@${remote_net}.${worker_id} 'sudo sh -c '\''${remote_tar_path}/dpu-sparkdpu > ${remote_tar_path}/dpdk_${worker_id}.txt 2>&1 &'\'''"
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} '\"'sudo /home/ubuntu/spark_dma_dpu/build/spark_dma_dpu -- > ${dpu_tar_path}/dpu_${worker_id}.txt 2>&1 &'\"''"
                ;;
            "dpunobuild")
                # echo_back "ssh ${username}@${remote_net}.${worker_id} 'sudo sh -c '\''${remote_tar_path}/dpu-sparkdpu > ${remote_tar_path}/dpdk_${worker_id}.txt 2>&1 &'\'''"
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} '\"'sudo /home/ubuntu/spark_dma_dpu/build/spark_dma_dpu -- > ${dpu_tar_path}/dpu_${worker_id}.txt 2>&1 &'\"''"
                ;;
            "dpuagent")
                # echo_back "ssh ${username}@${remote_net}.${worker_id} 'sudo sh -c '\''${remote_tar_path}/dpu-sparkdpu > ${remote_tar_path}/dpdk_${worker_id}.txt 2>&1 &'\'''"
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} '\"'sudo /home/ubuntu/spark_dma_dpu_with_agent/build/spark_dma_dpu -- > ${dpu_tar_path}/dpu_${worker_id}.txt 2>&1 &'\"''"
                ;;
            "dpuagentnobuild")
                # echo_back "ssh ${username}@${remote_net}.${worker_id} 'sudo sh -c '\''${remote_tar_path}/dpu-sparkdpu > ${remote_tar_path}/dpdk_${worker_id}.txt 2>&1 &'\'''"
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} '\"'sudo /home/ubuntu/spark_dma_dpu_with_agent/build/spark_dma_dpu -- > ${dpu_tar_path}/dpu_${worker_id}.txt 2>&1 &'\"''"
                ;;
            "dputpch")
                # echo_back "ssh ${username}@${remote_net}.${worker_id} 'sudo sh -c '\''${remote_tar_path}/dpu-sparkdpu > ${remote_tar_path}/dpdk_${worker_id}.txt 2>&1 &'\'''"
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} '\"'sudo /home/ubuntu/spark_dpu_tpch_with_agent/build/spark_dma_dpu -- > ${dpu_tar_path}/dpu_${worker_id}.txt 2>&1 &'\"''"
                ;;
            "dputpchnobuild")
                # echo_back "ssh ${username}@${remote_net}.${worker_id} 'sudo sh -c '\''${remote_tar_path}/dpu-sparkdpu > ${remote_tar_path}/dpdk_${worker_id}.txt 2>&1 &'\'''"
                echo_back "ssh ${username}@${remote_net}.${worker_id} 'ssh ${dpu_from_host} '\"'sudo /home/ubuntu/spark_dpu_tpch_with_agent/build/spark_dma_dpu -- > ${dpu_tar_path}/dpu_${worker_id}.txt 2>&1 &'\"''"
                ;;
            *)
                echo_erro "method name must be dpu(nobuild), dpuagent(nobuild) or dputpch"
                exit 1
                ;;
        esac
        sleep 0.5
    done
    sleep 0.5
    for worker_id in ${worker_ids[@]}
    do
        pid=`ssh ${username}@${remote_net}.${worker_id} "ssh ${dpu_from_host} pgrep spark_dma_dpu"`
        if [ ! $pid ]; then
            echo_warn "DPU not running on ${remote_net}.${worker_id}"
        fi
        sleep 0.5
    done
}

run_base() {
    
    MASTER=$1
    DRIMEM=$2
    EXEMEM=$3
    NUM_WORKER=$4
    NUM_MAPPER_PER_WORKER=$5
    NUM_REDUCER_PER_WORKER=$6
    NUM_KV=$7
    NUM_KEY=$8
    APP_PATH=$9
    # input_file=$7

    echo_back "timeout --signal=INT ${task_timeout} ${SPARK_HOME}/bin/spark-submit \
--class 'WordCount' \
--deploy-mode client \
--master spark://${MASTER}:7077 \
--driver-memory ${DRIMEM} \
--executor-memory ${EXEMEM} \
--conf spark.executor.cores=${NUM_MAPPER_PER_WORKER} \
--conf spark.driver.maxResultSize=4g \
${APP_PATH} \
${NUM_WORKER} ${NUM_MAPPER_PER_WORKER} ${NUM_REDUCER_PER_WORKER} ${NUM_KV} ${NUM_KEY} > ${remote_tar_path}/driver_log 2>&1"
run_exit_code=$?
}

run_dpu() {
    MASTER=$1
    DRIMEM=$2
    EXEMEM=$3
    NUM_WORKER=$4
    NUM_MAPPER_PER_WORKER=$5
    NUM_REDUCER_PER_WORKER=$6
    NUM_KV=$7
    NUM_KEY=$8
    APP_PATH=$9
    # input_file=$7
    echo_back "export LD_PRELOAD='librt.so'"
    # echo_back "export LD_SPARK_DPU='${remote_tar_path}/libspark_dpu.so'"
    echo_back "timeout --signal=INT ${task_timeout} ${SPARK_HOME}/bin/spark-submit \
--class 'WordCount' \
--deploy-mode client \
--master spark://${MASTER}:7077 \
--driver-memory ${DRIMEM} \
--executor-memory ${EXEMEM} \
--conf spark.driver.extraClassPath=${remote_tar_path}/spark-dpu-1.0-for-spark-2.3.0-jar-with-dependencies.jar \
--conf spark.driver.extraLibraryPath=${remote_tar_path} \
--conf spark.executor.extraClassPath=${remote_tar_path}/spark-dpu-1.0-for-spark-2.3.0-jar-with-dependencies.jar \
--conf spark.executor.extraLibraryPath=${remote_tar_path} \
--conf spark.shuffle.manager=org.apache.spark.shuffle.aggr.AGGRShuffleManager \
--conf spark.shuffle.compress=false \
--conf spark.executor.cores=${NUM_MAPPER_PER_WORKER} \
${APP_PATH} \
${NUM_WORKER} ${NUM_MAPPER_PER_WORKER} ${NUM_REDUCER_PER_WORKER} ${NUM_KV} ${NUM_KEY} > ${remote_tar_path}/driver_log 2>&1"
run_exit_code=$?
    echo_back "export LD_PRELOAD=''"
}

run_dpu_agent() {
    MASTER=$1
    DRIMEM=$2
    EXEMEM=$3
    NUM_WORKER=$4
    NUM_MAPPER_PER_WORKER=$5
    NUM_REDUCER_PER_WORKER=$6
    NUM_KV=$7
    NUM_KEY=$8
    APP_PATH=$9
    # input_file=$7
    echo_back "export LD_PRELOAD='librt.so'"
    # echo_back "export LD_SPARK_DPU='${remote_tar_path}/libspark_dpu.so'"
    # timeout --signal=INT ${task_timeout} 
    echo_back "${SPARK_HOME}/bin/spark-submit \
--class 'WordCount' \
--deploy-mode client \
--master spark://${MASTER}:7077 \
--driver-memory ${DRIMEM} \
--executor-memory ${EXEMEM} \
--conf spark.driver.extraClassPath=${remote_tar_path}/spark-dpu-with-agent-1.0-for-spark-2.3.0-jar-with-dependencies.jar \
--conf spark.driver.extraLibraryPath=${remote_tar_path} \
--conf spark.executor.extraClassPath=${remote_tar_path}/spark-dpu-with-agent-1.0-for-spark-2.3.0-jar-with-dependencies.jar \
--conf spark.executor.extraLibraryPath=${remote_tar_path} \
--conf spark.shuffle.manager=org.apache.spark.shuffle.aggr.AGGRShuffleManager \
--conf spark.shuffle.compress=false \
--conf spark.executor.cores=${NUM_MAPPER_PER_WORKER} \
--conf spark.driver.maxResultSize=4g \
${APP_PATH} \
${NUM_WORKER} ${NUM_MAPPER_PER_WORKER} ${NUM_REDUCER_PER_WORKER} ${NUM_KV} ${NUM_KEY} > ${remote_tar_path}/driver_log 2>&1"
run_exit_code=$?
    echo_back "export LD_PRELOAD=''"
}

run_dpu_tpch() {
    MASTER=$1
    DRIMEM=$2
    EXEMEM=$3
    NUM_WORKER=$4
    NUM_MAPPER_PER_WORKER=$5
    NUM_REDUCER_PER_WORKER=$6
    NUM_KV=$7
    NUM_KEY=$8
    APP_PATH=$9
    # input_file=$7
    echo_back "export LD_PRELOAD='librt.so'"
    # echo_back "export LD_SPARK_DPU='${remote_tar_path}/libspark_dpu.so'"
    echo_back "timeout --signal=INT ${task_timeout} ${SPARK_HOME}/bin/spark-submit \
--class 'WordCount' \
--deploy-mode client \
--master spark://${MASTER}:7077 \
--driver-memory ${DRIMEM} \
--executor-memory ${EXEMEM} \
--conf spark.driver.extraClassPath=${remote_tar_path}/spark-dpu-tpch-1.0-for-spark-2.3.0-jar-with-dependencies.jar \
--conf spark.driver.extraLibraryPath=${remote_tar_path} \
--conf spark.executor.extraClassPath=${remote_tar_path}/spark-dpu-tpch-1.0-for-spark-2.3.0-jar-with-dependencies.jar \
--conf spark.executor.extraLibraryPath=${remote_tar_path} \
--conf spark.shuffle.manager=org.apache.spark.shuffle.aggr.AGGRShuffleManager \
--conf spark.shuffle.compress=false \
--conf spark.executor.cores=${NUM_MAPPER_PER_WORKER} \
--conf spark.shuffle.io.maxRetries=0 \
--conf spark.shuffle.io.retryWait="60s" \
--conf spark.yarn.maxAppAttempts=1 \
--conf spark.yarn.max.executor.failures=0 \
${APP_PATH} \
${NUM_WORKER} ${NUM_MAPPER_PER_WORKER} ${NUM_REDUCER_PER_WORKER} ${NUM_KV} ${NUM_KEY} > ${remote_tar_path}/driver_log 2>&1"
run_exit_code=$?
    echo_back "export LD_PRELOAD=''"
}

run_ucx() {
    MASTER=$1
    DRIMEM=$2
    EXEMEM=$3
    NUM_WORKER=$4
    NUM_MAPPER_PER_WORKER=$5
    NUM_REDUCER_PER_WORKER=$6
    NUM_KV=$7
    NUM_KEY=$8
    APP_PATH=$9
    # input_file=$7

    echo_back "timeout --signal=INT ${task_timeout} ${SPARK_HOME}/bin/spark-submit \
--class 'WordCount' \
--deploy-mode client \
--master spark://${MASTER}:7077 \
--driver-memory ${DRIMEM} \
--executor-memory ${EXEMEM} \
--conf spark.driver.extraClassPath=${remote_tar_path}/spark-ucx-1.0-for-spark-2.4-jar-with-dependencies.jar:/usr/lib \
--conf spark.driver.extraLibraryPath=${remote_tar_path} \
--conf spark.executor.extraClassPath=${remote_tar_path}/spark-ucx-1.0-for-spark-2.4-jar-with-dependencies.jar:/usr/lib \
--conf spark.executor.extraLibraryPath=${remote_tar_path} \
--conf spark.shuffle.manager=org.apache.spark.shuffle.UcxShuffleManager \
--conf spark.executor.cores=${NUM_MAPPER_PER_WORKER} \
${APP_PATH} \
${NUM_WORKER} ${NUM_MAPPER_PER_WORKER} ${NUM_REDUCER_PER_WORKER} ${NUM_KV} ${NUM_KEY} > ${remote_tar_path}/driver_log 2>&1"
run_exit_code=$?
}

run_rdma() {
    MASTER=$1
    DRIMEM=$2
    EXEMEM=$3
    NUM_WORKER=$4
    NUM_MAPPER_PER_WORKER=$5
    NUM_REDUCER_PER_WORKER=$6
    NUM_KV=$7
    NUM_KEY=$8
    APP_PATH=$9
    # input_file=$7

    echo_back "timeout --signal=INT ${task_timeout} ${SPARK_HOME}/bin/spark-submit \
--class 'WordCount' \
--deploy-mode client \
--master spark://${MASTER}:7077 \
--driver-memory ${DRIMEM} \
--executor-memory ${EXEMEM} \
--conf spark.driver.extraClassPath=${remote_tar_path}/spark-rdma-3.1-for-spark-2.3.0-jar-with-dependencies.jar \
--conf spark.driver.extraLibraryPath=${remote_tar_path} \
--conf spark.executor.extraClassPath=${remote_tar_path}/spark-rdma-3.1-for-spark-2.3.0-jar-with-dependencies.jar \
--conf spark.executor.extraLibraryPath=${remote_tar_path} \
--conf spark.shuffle.manager=org.apache.spark.shuffle.rdma.RdmaShuffleManager \
--conf spark.executor.cores=${NUM_MAPPER_PER_WORKER} \
${APP_PATH} \
${NUM_WORKER} ${NUM_MAPPER_PER_WORKER} ${NUM_REDUCER_PER_WORKER} ${NUM_KV} ${NUM_KEY} > ${remote_tar_path}/driver_log 2>&1"
run_exit_code=$?
}

show_result() {
    app=$1

    case $app in
        "reduce")
            time_used=`grep -n 'Job 1 finished' ${remote_tar_path}/driver_log | awk '{printf $13 '\"'\n'\"'}'`
            ;;
        "group")
            time_used=`grep -n 'Job 1 finished' ${remote_tar_path}/driver_log | awk '{printf $13 '\"'\n'\"'}'`
            ;;
        "sql")
            time_used=`grep -n 'Job 1 finished' ${remote_tar_path}/driver_log | awk '{printf $13 '\"'\n'\"'}'`
            ;;
        "tpch")
            time_used=`grep -n 'Job 1 finished' ${remote_tar_path}/driver_log | awk '{printf $13 '\"'\n'\"'}'`
            ;;
        "filter")
            time_used=`grep -n 'Job 1 finished' ${remote_tar_path}/driver_log | awk '{printf $13 '\"'\n'\"'}'`
            ;;
        "distinct")
            time_used=`grep -n 'Job 1 finished' ${remote_tar_path}/driver_log | awk '{printf $13 '\"'\n'\"'}'`
            ;;
        "sort")
            time_used=`grep -n 'Job 2 finished' ${remote_tar_path}/driver_log | awk '{printf $13 '\"'\n'\"'}'`
            ;;
        *)
            echo_erro "Unknown app name : ${app}"
            exit 1
            ;;
    esac
    
    for worker_id in ${worker_ids[@]}
    do
        echo_back "ssh ${username}@${remote_net}.${worker_id} 'scp ${dpu_from_host}:${dpu_tar_path}/dpu_${worker_id}.txt ${remote_tar_path}'"
        echo_back "scp ${username}@${remote_net}.${worker_id}:${remote_tar_path}/dpu_${worker_id}.txt ${remote_tar_path}"
    done
    echo_info "Time used : ${time_used} s"
}

test_xxx() {
    method=$1
    app=$2
    
    MASTER=${remote_net}.${worker_ids[0]}
    NUM_WORKER=${#worker_ids[@]}

    case $app in
        "reduce")
            APP_PATH=${remote_tar_path}/reduceby-word-count_2.11-1.0.jar
            ;;
        "group")
            APP_PATH=${remote_tar_path}/groupby-word-count_2.11-1.0.jar
            ;;
        "sql")
            APP_PATH=${remote_tar_path}/sparksql-word-count_2.11-1.0.jar
            ;;
        "tpch")
            APP_PATH=${remote_tar_path}/tpch_2.11-1.0.jar
            ;;
        "filter")
            APP_PATH=${remote_tar_path}/filter_2.11-1.0.jar
            ;;
        "distinct")
            APP_PATH=${remote_tar_path}/distinct_2.11-1.0.jar
            ;;
        "sort")
            APP_PATH=${remote_tar_path}/sortby_2.11-1.0.jar
            ;;
        *)
            echo_erro "Unknown app name : ${app}"
            exit 1
            ;;
    esac

    stop_spark
    kill_dpu
    kill_agent

    set_slaves
    clean_debugOutput
    
    sleep 1
    start_spark
    sleep 1

    case $method in
        "base")
            run_base ${MASTER} ${DRIMEM} ${EXEMEM} ${NUM_WORKER} ${NUM_MAPPER_PER_WORKER} ${NUM_REDUCER_PER_WORKER} ${NUM_KV} ${NUM_KEY} ${APP_PATH}
            ;;
        "ucx")
            run_ucx ${MASTER} ${DRIMEM} ${EXEMEM} ${NUM_WORKER} ${NUM_MAPPER_PER_WORKER} ${NUM_REDUCER_PER_WORKER} ${NUM_KV} ${NUM_KEY} ${APP_PATH}
            ;; 
        "rdma")
            run_rdma ${MASTER} ${DRIMEM} ${EXEMEM} ${NUM_WORKER} ${NUM_MAPPER_PER_WORKER} ${NUM_REDUCER_PER_WORKER} ${NUM_KV} ${NUM_KEY} ${APP_PATH}
            ;; 
        "dpu")
            compile_dpu ${method}
            start_dpu ${method}
            sleep 10
            run_dpu ${MASTER} ${DRIMEM} ${EXEMEM} ${NUM_WORKER} ${NUM_MAPPER_PER_WORKER} ${NUM_REDUCER_PER_WORKER} ${NUM_KV} ${NUM_KEY} ${APP_PATH}
            ;;
        "dpunobuild")
            start_dpu ${method}
            sleep 10
            run_dpu ${MASTER} ${DRIMEM} ${EXEMEM} ${NUM_WORKER} ${NUM_MAPPER_PER_WORKER} ${NUM_REDUCER_PER_WORKER} ${NUM_KV} ${NUM_KEY} ${APP_PATH}
            ;;
        "dpuagent")
            compile_dpu ${method}
            start_dpu ${method}
            sleep 25
            compile_agent ${method}
            start_agent ${method}
            sleep 5
            run_dpu_agent ${MASTER} ${DRIMEM} ${EXEMEM} ${NUM_WORKER} ${NUM_MAPPER_PER_WORKER} ${NUM_REDUCER_PER_WORKER} ${NUM_KV} ${NUM_KEY} ${APP_PATH}
            ;;
        "dpuagentnobuild")
            start_dpu ${method}
            sleep 25
            start_agent ${method}
            sleep 5
            run_dpu_agent ${MASTER} ${DRIMEM} ${EXEMEM} ${NUM_WORKER} ${NUM_MAPPER_PER_WORKER} ${NUM_REDUCER_PER_WORKER} ${NUM_KV} ${NUM_KEY} ${APP_PATH}
            ;;
        "dputpch")
            compile_dpu ${method}
            start_dpu ${method}
            sleep 15
            compile_agent ${method}
            start_agent ${method}
            sleep 5
            run_dpu_tpch ${MASTER} ${DRIMEM} ${EXEMEM} ${NUM_WORKER} ${NUM_MAPPER_PER_WORKER} ${NUM_REDUCER_PER_WORKER} ${NUM_KV} ${NUM_KEY} ${APP_PATH}
            ;; 
        "dputpchnobuild")
            start_dpu ${method}
            sleep 15
            start_agent ${method}
            sleep 5
            run_dpu_tpch ${MASTER} ${DRIMEM} ${EXEMEM} ${NUM_WORKER} ${NUM_MAPPER_PER_WORKER} ${NUM_REDUCER_PER_WORKER} ${NUM_KV} ${NUM_KEY} ${APP_PATH}
            ;; 
    esac

    stop_spark
    term_dpu
    term_agent

    # sleep 10
    show_result ${app}

    sleep 0.5
}

cleanlog() {
    for worker_id in ${worker_ids[@]}
    do
        echo_back "ssh ${username}@${remote_net}.${worker_id} 'sudo rm -rf ${SPARK_HOME}/work/app-*'"
    done
}

if [ $# -eq 0 ]; then
    show_usage
else
    all_args=($*)
    inner_args=${all_args[*]:1:$#}
    case $1 in
        "base")
            test_xxx "base" $2
            ;;
        "ucx")
            test_xxx "ucx" $2
            ;;
        "rdma")
            test_xxx "rdma" $2
            ;;
        "dpu")
            test_xxx "dpu" $2
            ;;
        "dpunobuild")
            test_xxx "dpunobuild" $2
            ;;
        "dpuagent")
            test_xxx "dpuagent" $2
            ;;
        "dpuagentnobuild")
            test_xxx "dpuagentnobuild" $2
            ;;
        "dputpch")
            test_xxx "dputpch" $2
            ;;
        "dputpchnobuild")
            test_xxx "dputpchnobuild" $2
            ;;
        "stop")
            stop_spark
            stop_dpu
            ;;
        "startspark")
            MASTER=${remote_net}.1
            set_slaves
            start_spark
            ;;
        "cleanlog")
            cleanlog
            ;;
        *)
            show_usage
            ;;
    esac
fi

echo_info "Exit code : ${run_exit_code}"
exit $run_exit_code
