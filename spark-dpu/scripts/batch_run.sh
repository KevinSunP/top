#!/bin/bash

# ==============================================
# 批量运行脚本配置参数
# 请根据实际需求修改以下变量
# ==============================================

# 要运行的脚本的路径
RUN_SCRIPT="/home/sjq/spark-dpu/scripts/run.sh"
RUN_SCRIPT_ARGUMENT="ucx sort"

WORKLOAD_NAME="sort_ucx_01"

# 成功运行次数（忽略失败次数）
RUN_COUNT=10

# 超时时间（秒）
TIMEOUT=600

# 优雅终止超时时间（秒）- 用于SIGTERM后的清理等待
GRACEFUL_TIMEOUT=60

# 输出根目录
OUTPUT_BASE="/home/sjq/SparkDPU_Results/${WORKLOAD_NAME}"

# 输出文件夹命名格式（使用 %d 作为序号占位符）
OUTPUT_DIR_FORMAT="run_%03d"

# 失败输出根目录
FAILURE_OUTPUT_BASE="/home/sjq/SparkDPU_Results/${WORKLOAD_NAME}_failures"

# 失败输出文件夹命名格式
FAILURE_OUTPUT_DIR_FORMAT="failed_run_%03d"

# 结果文件路径
RESULT_FILES=(
    "/home/sjq/target/driver_log"
    "/home/sjq/target/agent_output.txt"
    "/home/sjq/target/dpu_1.txt"
    "/home/sjq/target/dpu_2.txt"
    "/home/sjq/target/result_0.txt"
)

# 结果文件夹路径
RESULT_FOLDERS=(
    "/home/sjq/target/ipcOutput"
    "/home/sjq/target/managerOutput"
    "/home/sjq/target/writeOutput"
    "/home/sjq/target/readOutput"
    "/home/sjq/target/fetchOutput"
)

# ==============================================
# 主程序 - 请勿修改以下代码
# ==============================================

# 设置错误处理
set -euo pipefail

# 创建输出根目录
mkdir -p "$OUTPUT_BASE"
mkdir -p "$FAILURE_OUTPUT_BASE"

# 函数：获取当前时间戳（毫秒）
get_timestamp() {
    date +%s%3N
}

# 函数：获取高精度时间戳（纳秒级）
get_precise_timestamp() {
    date +%s.%N
}

# 函数：计算时间差（毫秒）
calculate_duration() {
    local start=$1
    local end=$2
    echo $((end - start))
}

# 函数：转换 jiffies 到秒
jiffies_to_seconds() {
    local jiffies=$1
    local clk_tck=$(getconf CLK_TCK)
    echo "scale=6; $jiffies / $clk_tck" | bc -l
}

# 函数：递归复制文件夹
copy_folder_recursive() {
    local src_folder=$1
    local dest_folder=$2
    
    if [ -d "$src_folder" ]; then
        mkdir -p "$dest_folder"
        cp -r "$src_folder"/* "$dest_folder/" 2>/dev/null || true
    fi
}

# 函数：递归获取所有子进程PID
get_all_children() {
    local parent_pid=$1
    local children=$(pgrep -P $parent_pid 2>/dev/null)
    
    echo $parent_pid
    for child in $children; do
        get_all_children $child
    done
}

# 函数：获取所有Java进程的PID
get_all_java_pids() {
    # 使用pgrep查找所有Java进程
    pgrep -f "java" 2>/dev/null || echo ""
}

# 函数：强制终止所有Java进程
kill_all_java_processes() {
    echo "强制终止所有Java进程"
    local java_pids=$(get_all_java_pids)
    if [ -n "$java_pids" ]; then
        for pid in $java_pids; do
            kill -KILL "$pid" 2>/dev/null || true
        done
    fi
}

# 函数：从/proc/stat获取系统总CPU时间
get_total_cpu_time() {
    # 返回：user + nice + system + idle + iowait + irq + softirq
    awk '/^cpu / {print $2+$3+$4+$5+$6+$7+$8}' /proc/stat
}

# 函数：从/proc/[pid]/stat获取进程CPU时间（仅当前进程）
get_process_cpu_time() {
    local pid=$1
    if [ -f "/proc/$pid/stat" ]; then
        awk '{print $14+$15}' "/proc/$pid/stat" 2>/dev/null || echo "0"
    else
        echo "0"
    fi
}

# 函数：从/proc/[pid]/stat获取进程总CPU时间（包括子进程）
get_process_total_cpu_time() {
    local pid=$1
    if [ -f "/proc/$pid/stat" ]; then
        # 获取utime(14) + stime(15) + cutime(16) + cstime(17)
        awk '{print $14+$15+$16+$17}' "/proc/$pid/stat" 2>/dev/null || echo "0"
    else
        echo "0"
    fi
}

# 函数：监控所有Java进程的CPU使用率（在run.sh运行时）
monitor_java_cpu() {
    local output_file=$1
    local script_pid=$2  # run.sh进程的PID
    local cpu_time_file="$output_file.cpu_time"
    
    echo "时间戳,CPU使用率(%),平均CPU使用率(%),进程数量,所有PID" > "$output_file"
    echo "0" > "$cpu_time_file"
    
    local total_cpu_usage=0
    local sample_count=0
    local total_cpu_time_ms=0
    
    # 获取系统时钟频率
    local HZ=$(getconf CLK_TCK)
    
    # 初始化前一次测量值
    local prev_timestamp=$(get_precise_timestamp)
    local prev_total_cpu_time=$(get_total_cpu_time)
    local prev_process_cpu_time=0
    local all_pids_prev=($(get_all_java_pids | sort -u))
    for java_pid in "${all_pids_prev[@]}"; do
        prev_process_cpu_time=$((prev_process_cpu_time + $(get_process_total_cpu_time $java_pid)))
    done
    
    # 监控循环 - 持续监控直到run.sh进程结束
    while kill -0 "$script_pid" 2>/dev/null; do
        # 获取所有Java进程
        local all_pids=($(get_all_java_pids | sort -u))
        local process_count=${#all_pids[@]}
        
        if [ $process_count -gt 0 ]; then
            # 获取当前时间戳和系统CPU时间
            local current_timestamp=$(get_precise_timestamp)
            local current_total_cpu_time=$(get_total_cpu_time)
            local current_process_cpu_time=0
            
            for java_pid in "${all_pids[@]}"; do
                current_process_cpu_time=$((current_process_cpu_time + $(get_process_total_cpu_time $java_pid)))
            done
            
            # 计算时间间隔（秒）
            local time_diff=$(echo "$current_timestamp - $prev_timestamp" | bc -l)
            
            # 计算CPU时间差值
            local total_cpu_diff=$((current_total_cpu_time - prev_total_cpu_time))
            local process_cpu_diff=$((current_process_cpu_time - prev_process_cpu_time))
            
            # 计算CPU使用率（基于实际时间间隔，更准确）
            local current_cpu_percent="0.00"
            if [ $(echo "$time_diff > 0" | bc -l) -eq 1 ] && [ $total_cpu_diff -gt 0 ]; then
                # 转换为秒
                local process_cpu_sec=$(jiffies_to_seconds $process_cpu_diff)
                local total_cpu_sec=$(jiffies_to_seconds $total_cpu_diff)
                
                # 基于实际时间间隔计算使用率
                current_cpu_percent=$(echo "scale=2; $process_cpu_sec * 100 / $time_diff" | bc -l)
                
                # 确保CPU使用率在合理范围内
                if [ $(echo "$current_cpu_percent < 0" | bc -l) -eq 1 ]; then
                    current_cpu_percent="0.00"
                # elif [ $(echo "$current_cpu_percent > 100" | bc -l) -eq 1 ]; then
                #     current_cpu_percent="100.00"
                fi
                
                # 累计CPU使用率
                total_cpu_usage=$(echo "scale=2; $total_cpu_usage + $current_cpu_percent" | bc -l)
                sample_count=$((sample_count + 1))
            fi
            
            # 计算平均CPU使用率
            local avg_cpu_percent="0.00"
            if [ $sample_count -gt 0 ]; then
                avg_cpu_percent=$(echo "scale=2; $total_cpu_usage / $sample_count" | bc -l)
            fi
            
            # 计算当前所有Java进程的总CPU时间（毫秒）
            local current_cpu_time_ms=0
            for java_pid in "${all_pids[@]}"; do
                if [ -f "/proc/$java_pid/stat" ]; then
                    local stat_content
                    stat_content=$(cat "/proc/$java_pid/stat")
                    local utime=$(echo "$stat_content" | awk '{print $14}')
                    local stime=$(echo "$stat_content" | awk '{print $15}')
                    local cutime=$(echo "$stat_content" | awk '{print $16}')
                    local cstime=$(echo "$stat_content" | awk '{print $17}')
                    current_cpu_time_ms=$(( current_cpu_time_ms + (utime + stime + cutime + cstime) * 1000 / HZ ))
                fi
            done
            
            # 更新总CPU时间
            total_cpu_time_ms=$( [ $total_cpu_time_ms -gt $current_cpu_time_ms ] && echo $total_cpu_time_ms || echo $current_cpu_time_ms )
            echo "$total_cpu_time_ms" > "$cpu_time_file"
            
            local timestamp=$(date +%s%3N)
            echo "${timestamp},${current_cpu_percent},${avg_cpu_percent},${process_count},${all_pids[*]}" >> "$output_file"
            
            # 更新前一次测量值
            prev_timestamp=$current_timestamp
            prev_total_cpu_time=$current_total_cpu_time
            prev_process_cpu_time=$current_process_cpu_time
            
            sleep 1
        else
            local timestamp=$(date +%s%3N)
            echo "${timestamp},0.00,0.00,0," >> "$output_file"
            sleep 1
        fi
    done
    
    # 最终更新CPU时间文件
    echo "$total_cpu_time_ms" > "$cpu_time_file"
}

# 函数：运行单个测试
# 返回值: 0表示成功, 1表示超时
run_single_test() {
    local run_number=$1
    local output_dir=$2
    
    echo "=== 开始第 ${run_number} 次运行 ==="
    
    # 创建输出目录
    mkdir -p "$output_dir"
    
    # 记录开始时间
    local start_time=$(get_timestamp)

    # 启动 run.sh 并记录 PID
    bash "$RUN_SCRIPT" $RUN_SCRIPT_ARGUMENT > "${output_dir}/output.log" 2>&1 &
    local script_pid=$!

    # 启动 CPU 监控（监控所有Java进程，基于run.sh进程状态）
    monitor_java_cpu "${output_dir}/cpu_usage.csv" "$script_pid" &
    local monitor_pid=$!
    
    # 等待进程结束或超时
    local timed_out=0
    local script_exit_code=0
    local end_time

    # 等待进程完成，带有超时处理
    local waited=0
    while [ $waited -lt $TIMEOUT ]; do
        if ! kill -0 "$script_pid" 2>/dev/null; then
            # 进程已结束，等待获取退出状态
            wait "$script_pid" 2>/dev/null || script_exit_code=$?
            break
        fi
        sleep 1
        waited=$((waited + 1))
    done

    if kill -0 "$script_pid" 2>/dev/null; then
        # 超时处理
        timed_out=1
        echo "运行超时，尝试优雅终止以允许清理"
        # 发送SIGTERM以优雅终止，希望脚本继续清理
        kill -TERM "$script_pid" 2>/dev/null || true
        
        # 等待清理完成，使用可配置的优雅终止超时时间
        local cleanup_waited=0
        while [ $cleanup_waited -lt $GRACEFUL_TIMEOUT ]; do
            if ! kill -0 "$script_pid" 2>/dev/null; then
                wait "$script_pid" 2>/dev/null || script_exit_code=$?
                break
            fi
            sleep 1
            cleanup_waited=$((cleanup_waited + 1))
        done
        
        if kill -0 "$script_pid" 2>/dev/null; then
            echo "清理超时，强制终止进程"
            # 停止监控进程
            kill "$monitor_pid" 2>/dev/null || true
            wait "$monitor_pid" 2>/dev/null || true
            # 强制终止run.sh进程和所有Java进程
            kill -TERM "$script_pid" 2>/dev/null || true
            sleep 1
            kill -KILL "$script_pid" 2>/dev/null || true
            # 强制终止所有Java进程
            kill_all_java_processes
        else
            echo "清理完成"
            # 等待监控进程结束
            wait "$monitor_pid" 2>/dev/null || true
        fi
    else
        # 进程正常结束，检查退出状态
        if [ $script_exit_code -ne 0 ]; then
            # run.sh自身超时或失败，处理逻辑与超时相同
            timed_out=1
            echo "run.sh执行失败，退出码: $script_exit_code，按超时处理"
            # 强制终止所有Java进程
            kill_all_java_processes
        else
            echo "运行完成"
        fi
        # 等待 CPU 监控进程结束（监控进程会在run.sh结束时自动退出）
        wait "$monitor_pid" 2>/dev/null || true
    fi

    end_time=$(get_timestamp)
    
    # 计算执行时间
    local total_time=$(calculate_duration "$start_time" "$end_time")
    local total_time_sec=$(echo "scale=3; $total_time / 1000" | bc)
    
    # 从监控文件中获取 CPU 时间
    local cpu_time_ms=0
    local cpu_time_file="${output_dir}/cpu_usage.csv.cpu_time"
    if [ -f "$cpu_time_file" ]; then
        cpu_time_ms=$(cat "$cpu_time_file")
    fi
    
    local cpu_time_sec=$(echo "scale=3; $cpu_time_ms / 1000" | bc)
    
    # 保存时间信息
    cat > "${output_dir}/timing.txt" << EOF
开始时间: $start_time
结束时间: $end_time
总执行时间(ms): $total_time
总执行时间(s): $total_time_sec
CPU时间(ms): $cpu_time_ms
CPU时间(s): $cpu_time_sec
是否超时: $timed_out
EOF
    
    # 如果超时，先复制到失败目录，然后删除输出目录并返回错误
    if [ $timed_out -eq 1 ]; then
        # 复制结果文件
        for result_file in "${RESULT_FILES[@]}"; do
            if [ -f "$result_file" ]; then
                cp "$result_file" "$output_dir/"
            fi
        done
    
        # 复制文件夹
        for folder in "${RESULT_FOLDERS[@]}"; do
            if [ -n "$folder" ]; then
                copy_folder_recursive "$folder" "$output_dir/$(basename "$folder")"
            fi
        done
        
        # 创建失败输出目录（使用失败次数编号）
        local failure_count=$((failed_runs + 1))
        local failure_dir_name=$(printf "$FAILURE_OUTPUT_DIR_FORMAT" $failure_count)
        local failure_dir="${FAILURE_OUTPUT_BASE}/${failure_dir_name}"
        
        echo "保存失败结果到: $failure_dir"
        mkdir -p "$failure_dir"
        
        # 复制所有内容到失败目录
        if [ -d "$output_dir" ]; then
            cp -r "$output_dir"/* "$failure_dir/" 2>/dev/null || true
        fi
        
        echo "删除超时的输出目录: $output_dir"
        rm -rf "$output_dir"
        return 1
    fi
    
    # 复制结果文件
    for result_file in "${RESULT_FILES[@]}"; do
        if [ -f "$result_file" ]; then
            cp "$result_file" "$output_dir/"
        fi
    done
    
    # 复制文件夹
    for folder in "${RESULT_FOLDERS[@]}"; do
        if [ -n "$folder" ]; then
            copy_folder_recursive "$folder" "$output_dir/$(basename "$folder")"
        fi
    done
    
    echo "=== 第 ${run_number} 次运行完成 ==="
    echo "输出目录: $output_dir"
    echo "总时间: ${total_time_sec}秒"
    echo "CPU时间: ${cpu_time_sec}秒"
    echo ""
    
    return 0
}

# 主循环
echo "开始批量运行脚本"
echo "运行脚本: $RUN_SCRIPT"
echo "运行脚本参数: $RUN_SCRIPT_ARGUMENT"
echo "负载名称: $WORKLOAD_NAME"
echo "运行次数: $RUN_COUNT"
echo "超时时间: ${TIMEOUT}秒"
echo "优雅终止超时时间: ${GRACEFUL_TIMEOUT}秒"
echo "输出基目录: $OUTPUT_BASE"
echo "失败输出基目录: $FAILURE_OUTPUT_BASE"
echo "=============================================="

# 初始化计数器
successful_runs=0
failed_runs=0
current_run_number=1

for ((i=1; i<=RUN_COUNT; i++)); do
    # 创建输出目录（使用成功的运行次数进行编号）
    output_dir_name=$(printf "$OUTPUT_DIR_FORMAT" $current_run_number)
    output_dir="${OUTPUT_BASE}/${output_dir_name}"
    
    # 运行单个测试
    if run_single_test "$i" "$output_dir"; then
        # 运行成功，递增成功运行计数器和当前运行编号
        successful_runs=$((successful_runs + 1))
        current_run_number=$((current_run_number + 1))
    else
        # 运行失败（超时），递增失败运行计数器
        failed_runs=$((failed_runs + 1))
        i=$((i - 1))
    fi
done

echo "=============================================="
echo "批量运行完成!"
echo "总运行次数: $RUN_COUNT"
echo "成功运行次数: $successful_runs"
echo "失败运行次数: $failed_runs"
echo "所有成功结果保存在: $OUTPUT_BASE"