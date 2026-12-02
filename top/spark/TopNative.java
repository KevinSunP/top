package org.apache.spark.shuffle.top;

import java.nio.ByteBuffer;

/** One native runtime per executor, with mapper state owned by each Spark task. */
public final class TopNative {
    static { System.loadLibrary("top_shuffle"); }
    public static native long open(String config, long writeSize, long readSize, long spillSize,
                                   boolean variableInput, boolean jvmFinal, long bufferSize, String bufferDirectory);
    public static native void checkFilter(long runtime, int field, int minimum, int maximum);
    public static native void checkQuery(long runtime, int mode, long k, String buildDigest);
    public static native long mapperOpen(long runtime, int mapper, int[] bounds);
    public static native void append(long mapper, ByteBuffer pairs, int count);
    public static native void finish(long mapper);
    public static native int read(long runtime, int reducer, long offset, ByteBuffer pairs);
    public static native void finishRead(long runtime, int reducer, long records);
    public static native String statistics(long runtime);
    public static native void complete(long runtime);
    public static native void abort(long runtime);
    public static native void close(long runtime);
    public static native int partition(int key, int value, int reducers, boolean distinct, int[] bounds);
    private TopNative() {}
}
