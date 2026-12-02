package org.apache.spark.shuffle.top;

/** One invocation owns every declared local contributor and both collective phases. */
public final class TopCollectiveNative {
    static { System.loadLibrary("top_collective"); }
    public static native String run(String config, int rank, long epoch, String input, String output);
    private TopCollectiveNative() {}
}
