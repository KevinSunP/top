#!/bin/bash

scrp_path=$(cd `dirname $0`; pwd)
. ${scrp_path}/utils.sh

################################################################

THIS_PATH="scripts/compile.sh"

show_usage() {
    appname=$0
    echo_info "Usage: ${appname} [Options]"
    echo_info "     [NO OPTION]    Compile all."
    echo_info "     java           Compile jar files locally."
    echo_info "     dma           Compile dma files on servers."
    echo_info "     copy           Send compiled jar files to servers."
}

compile_java() {
    all_args=($*)
    # if [ $# -eq 0 ] || [ $(contains "dpu" ${all_args[@]}) == "y" ]; then
    #     echo_back "cd ${dpu_path}"
    #     echo_back "make"
    # fi
    if [ $# -eq 0 ] || [ $(contains "dpuagent" ${all_args[@]}) == "y" ]; then
        echo_back "cd ${dpu_agent_path}"
        echo_back "make"
    fi
    # if [ $# -eq 0 ] || [ $(contains "dputpch" ${all_args[@]}) == "y" ]; then
    #     echo_back "cd ${dpu_tpch_path}"
    #     echo_back "make"
    # fi
    if [ $# -eq 0 ] || [ $(contains "app" ${all_args[@]}) == "y" ]; then
        echo_back "cd ${app_path}/reduceby"
        echo_back "sbt package"
        echo_back "cd ${app_path}/distinct"
        echo_back "sbt package"
        echo_back "cd ${app_path}/sortby"
        echo_back "sbt package"
        echo_back "cd ${app_path}/tpch"
        echo_back "sbt package"
        # echo_back "cd ${app_path}/groupby"
        # echo_back "sbt package"
        # echo_back "cd ${app_path}/sparksql"
        # echo_back "sbt package"
        # echo_back "cd ${app_path}/filter"
        # echo_back "sbt package"
    fi
    if [ $(contains "reduceby" ${all_args[@]}) == "y" ]; then
        echo_back "cd ${app_path}/reduceby"
        echo_back "sbt package"
    fi
    if [ $(contains "distinct" ${all_args[@]}) == "y" ]; then
        echo_back "cd ${app_path}/distinct"
        echo_back "sbt package"
    fi
    if [ $(contains "sortby" ${all_args[@]}) == "y" ]; then
        echo_back "cd ${app_path}/sortby"
        echo_back "sbt package"
    fi
    if [ $(contains "tpch" ${all_args[@]}) == "y" ]; then
        echo_back "cd ${app_path}/tpch"
        echo_back "sbt package"
    fi
}

compile_dma() {
    for worker_id in ${worker_ids[@]}
    do
        dst="${host_prefix}${worker_id}"
        # compile dma module on dpu host
        echo_back "ssh ${dst} 'mkdir -p ${remote_tar_path}'"
        # echo_back "ssh ${dst} 'cd ${remote_proj_path}/SparkDPU/dma;mkdir -p bin;cd bin;export JAVA_HOME=${remote_java_home};cmake ..;make -j 4;cp --remove-destination ${remote_proj_path}/SparkDPU/dma/bin/libspark_dpu.so ${remote_tar_path}/libspark_dpu.so'"
        echo_back "ssh ${dst} 'cd ${remote_proj_path}/SparkDPU_with_agent/dma;mkdir -p bin;cd bin;export JAVA_HOME=${remote_java_home};cmake ..;make -j 4;cp --remove-destination ${remote_proj_path}/SparkDPU_with_agent/dma/bin/libspark_dpu_with_agent.so ${remote_tar_path}/libspark_dpu_with_agent.so'"
        # echo_back "ssh ${dst} 'cd ${remote_proj_path}/SparkDPUTPCH/dma;mkdir -p bin;cd bin;export JAVA_HOME=${remote_java_home};cmake ..;make -j 4;cp --remove-destination ${remote_proj_path}/SparkDPUTPCH/dma/bin/libspark_dpu_tpch.so ${remote_tar_path}/libspark_dpu_tpch.so'"
    done
}

# 3
copy_java() {
    all_args=($*)
    for worker_id in ${worker_ids[@]}
    do
        dst="${host_prefix}${worker_id}"
        echo_back "ssh ${dst} 'mkdir -p ${remote_tar_path}'"
        # if [ $# -eq 0 ] || [ $(contains "dpu" ${all_args[@]}) == "y" ]; then
        #     echo_back "scp ${dpu_path}/target/spark-dpu-1.0-for-spark-2.3.0-jar-with-dependencies.jar ${dst}:${remote_tar_path}"
        # fi
        if [ $# -eq 0 ] || [ $(contains "dpuagent" ${all_args[@]}) == "y" ]; then
            echo_back "scp ${dpu_agent_path}/target/spark-dpu-with-agent-1.0-for-spark-2.3.0-jar-with-dependencies.jar ${dst}:${remote_tar_path}"
        fi
        # if [ $# -eq 0 ] || [ $(contains "dputpch" ${all_args[@]}) == "y" ]; then
        #     echo_back "scp ${dpu_tpch_path}/target/spark-dpu-tpch-1.0-for-spark-2.3.0-jar-with-dependencies.jar ${dst}:${remote_tar_path}"
        # fi
        if [ $# -eq 0 ] || [ $(contains "app" ${all_args[@]}) == "y" ]; then
            echo_back "scp ${app_path}/reduceby/target/scala-2.11/reduceby-word-count_2.11-1.0.jar ${dst}:${remote_tar_path}"
            echo_back "scp ${app_path}/distinct/target/scala-2.11/distinct_2.11-1.0.jar ${dst}:${remote_tar_path}"
            echo_back "scp ${app_path}/sortby/target/scala-2.11/sortby_2.11-1.0.jar ${dst}:${remote_tar_path}"
            echo_back "scp ${app_path}/tpch/target/scala-2.11/tpch_2.11-1.0.jar ${dst}:${remote_tar_path}"
            # echo_back "scp ${app_path}/groupby/target/scala-2.11/groupby-word-count_2.11-1.0.jar ${dst}:${remote_tar_path}"
            # echo_back "scp ${app_path}/sparksql/target/scala-2.11/sparksql-word-count_2.11-1.0.jar ${dst}:${remote_tar_path}"
            # echo_back "scp ${app_path}/filter/target/scala-2.11/filter_2.11-1.0.jar ${dst}:${remote_tar_path}"
        fi
        if [ $(contains "reduceby" ${all_args[@]}) == "y" ]; then
            echo_back "scp ${app_path}/reduceby/target/scala-2.11/reduceby-word-count_2.11-1.0.jar ${dst}:${remote_tar_path}"
        fi
        if [ $(contains "distinct" ${all_args[@]}) == "y" ]; then
            echo_back "scp ${app_path}/distinct/target/scala-2.11/distinct_2.11-1.0.jar ${dst}:${remote_tar_path}"
        fi
        if [ $(contains "sortby" ${all_args[@]}) == "y" ]; then
            echo_back "scp ${app_path}/sortby/target/scala-2.11/sortby_2.11-1.0.jar ${dst}:${remote_tar_path}"
        fi
        if [ $(contains "tpch" ${all_args[@]}) == "y" ]; then
            echo_back "scp ${app_path}/tpch/target/scala-2.11/tpch_2.11-1.0.jar ${dst}:${remote_tar_path}"
        fi
    done
}

do_compile() {
    compile_java
    compile_dma
    copy_java
}

do_clean() {
    echo_back "rm -rf ${build_path}"
    for worker_id in ${worker_ids[@]}
    do
        dst="${host_prefix}${worker_id}"
        echo_back "ssh ${dst} 'rm -rf ${remote_tar_path}'"
    done
}

if [ $# -eq 0 ]; then
    do_compile
else
    all_args=($*)
    inner_args=${all_args[*]:1:$#}
    case $1 in
        dma)
            compile_dma
            ;;
        java)
            compile_java ${inner_args}
            ;;
        copy)
            copy_java ${inner_args}
            ;;
        javacopy)
            compile_java ${inner_args}
            copy_java ${inner_args}
            ;;
        *)
            show_usage
            ;;
    esac
fi
