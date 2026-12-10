package benchmark;

import java.util.ArrayList;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.hadoop.fs.FileSystem;
import org.apache.spark.SparkEnv;
import org.apache.spark.api.java.JavaSparkContext;
import io.indextables.tantivy4java.split.FfiProfiler;
import io.indextables.tantivy4java.split.SplitCacheManager;

public final class WideMetrics {
    private static Map<String, Long> counters() {
        Map<String, Long> counts = new LinkedHashMap<>();
        counts.put("native_s3_bytes", SplitCacheManager.getObjectStorageBytesFetched());
        counts.put("s3a_bytes", FileSystem.getAllStatistics().stream()
            .filter(s -> "s3a".equals(s.getScheme())).mapToLong(FileSystem.Statistics::getBytesRead).sum());
        FfiProfiler.snapshot().forEach((name, value) -> {
            counts.put("profile_ns:" + name, value.getTotalNanos());
            counts.put("profile_calls:" + name, value.getCount());
        });
        FfiProfiler.cacheCounters().forEach((name, value) -> counts.put("cache:" + name, value));
        return counts;
    }

    public static Map<String, Map<String, Long>> snapshot(JavaSparkContext sc) {
        Map<String, Map<String, Long>> result = new LinkedHashMap<>();
        List<Integer> slots = new ArrayList<>();
        for (int i = 0; i < 20; i++) slots.add(i);
        for (int attempt = 0; result.size() < 4 && attempt < 3; attempt++) {
            sc.parallelize(slots, slots.size()).map(ignored -> {
                if (!FfiProfiler.isEnabled()) FfiProfiler.enable();
                Thread.sleep(350);
                Map<String, Map<String, Long>> local = new LinkedHashMap<>();
                local.put(SparkEnv.get().executorId(), counters());
                return local;
            }).collect().forEach(result::putAll);
        }
        if (result.size() != 4) {
            throw new IllegalStateException("Expected 4 stable executors, saw " + result.keySet());
        }
        if (!FfiProfiler.isEnabled()) FfiProfiler.enable();
        result.put("driver", counters());
        return result;
    }
}
