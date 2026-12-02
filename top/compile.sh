#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"

usage() {
    echo 'Usage: ./compile.sh [all|cpu|host|dpu|spark|mpi]'
    echo 'Spark requires JAVA_HOME (JDK 8) and SPARK_HOME (Spark 2.4.8 with Scala 2.11).'
    echo 'Hardware targets require DOCA, DPDK and libibverbs. MPI uses MPICC (default mpicc).'
}
target=${1:-all}
case "$target" in
    -h|--help) usage; exit 0 ;;
    all|cpu|host|dpu|spark|mpi) ;;
    *) usage >&2; exit 2 ;;
esac
[[ $# -le 1 ]] || { usage >&2; exit 2; }
if [[ $target == all || $target == spark ]]; then
    : "${JAVA_HOME:?Set JAVA_HOME to a JDK 8 installation}"
    : "${SPARK_HOME:?Set SPARK_HOME to a Spark 2.4.8 installation}"
fi
if [[ $target == all || $target == dpu ]]; then
    multiarch=$("${CC:-cc}" -print-multiarch)
    export PKG_CONFIG_PATH="${PKG_CONFIG_PATH:+$PKG_CONFIG_PATH:}/opt/mellanox/dpdk/lib/$multiarch/pkgconfig"
fi
jobs=${JOBS:-$(getconf _NPROCESSORS_ONLN)}
native() {
    make -f native/Makefile -j "$jobs" ROLE="$1" "${@:2}"
}
if [[ $target == cpu || $target == all ]]; then
    native cpu
    native alpha-tcp
fi
if [[ $target == host || $target == all ]]; then
    native host
    native alpha-native build/alpha-native-host
fi
if [[ $target == dpu || $target == all ]]; then
    native dpu
    native alpha-native build/alpha-native-dpu
fi
case "$target" in
    host|dpu|all) native transport ;;
esac
case "$target" in
    cpu|host|dpu|all) native bench; native collective ;;
esac
case "$target" in
    mpi|all) native mpi ;;
esac
if [[ $target == spark || $target == all ]]; then
    native jni
    native collective-jni
    cxx=${CXX:-g++}
    "$cxx" -O3 -std=c++17 -fopenmp application/text.cpp -o build/text
    "$cxx" -O3 -std=c++17 -fopenmp application/taxi.cpp -o build/taxi
    "$cxx" -O3 -std=c++17 -fopenmp -fPIC -shared application/hits.cpp -o build/hits.so
    classes=$(mktemp -d build/classes.XXXXXXXX)
    trap 'rm -rf -- "$classes"' EXIT
    "$JAVA_HOME/bin/javac" -d "$classes" spark/*.java
    "$JAVA_HOME/bin/java" -cp "$SPARK_HOME/jars/*:$classes" scala.tools.nsc.Main \
        -usejavacp -d "$classes" spark/*.scala spark/optimized/*.scala application/*.scala
    mkdir -p "$classes/META-INF/services"
    echo org.apache.spark.scheduler.TopClusterManager > "$classes/META-INF/services/org.apache.spark.scheduler.ExternalClusterManager"
    "$JAVA_HOME/bin/jar" cf "$classes.jar" -C "$classes" .
    mv -- "$classes.jar" build/top.jar
    python3 -c 'import pathlib, py_compile
for source in [*pathlib.Path("application").glob("*.py"), pathlib.Path("spark/session.py")]:
    py_compile.compile(str(source), "build/" + source.stem + ".pyc", doraise=True)'
fi
