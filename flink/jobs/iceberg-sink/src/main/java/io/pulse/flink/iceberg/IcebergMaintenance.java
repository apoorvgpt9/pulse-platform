package io.pulse.flink.iceberg;

import io.pulse.flink.common.JobSettings;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.actions.Actions;
import org.apache.iceberg.rest.RESTCatalog;

/**
 * Phase 7: table maintenance for the lake (ADR 0015). Streaming commits at every checkpoint leave
 * many small files; this compacts them (rewrite data files to the target size) and expires old
 * snapshots (keeping the last N and anything younger than the retention), so metadata and storage
 * stay bounded. Time travel is possible within the retention only, which the ADR states.
 */
public final class IcebergMaintenance {
  private IcebergMaintenance() {}

  public static void main(String[] args) throws Exception {
    JobSettings s = JobSettings.from(args);
    Map<String, String> props = new HashMap<>(Lake.catalog(s));
    props.remove("type");
    props.remove("catalog-type");
    CatalogLoader loader =
        CatalogLoader.custom(
            "ice", props, new org.apache.hadoop.conf.Configuration(), RESTCatalog.class.getName());
    String[] tables = s.get("tables", "raw.events,features.request_vectors").split(",");
    long retainMs = s.getLong("retain-hours", 24) * 3_600_000L;
    int retainLast = (int) s.getLong("retain-last", 5);
    long targetBytes = s.getLong("target-file-bytes", 128L * 1024 * 1024);
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(s.parallelism);
    org.apache.iceberg.catalog.Catalog cat = loader.loadCatalog();
    try {
      for (String t : tables) {
        Table table = cat.loadTable(TableIdentifier.parse(t));
        int before = countFiles(table);
        var result =
            Actions.forTable(env, table)
                .rewriteDataFiles()
                .targetSizeInBytes(targetBytes)
                .execute();
        table.refresh();
        Snapshot current = table.currentSnapshot();
        table
            .expireSnapshots()
            .expireOlderThan(System.currentTimeMillis() - retainMs)
            .retainLast(retainLast)
            .commit();
        table.refresh();
        int snapshots = 0;
        for (Snapshot ignored : table.snapshots()) {
          snapshots++;
        }
        System.out.printf(
            "{\"table\":\"%s\",\"files_before\":%d,\"files_after\":%d,\"rewritten\":%d,"
                + "\"added\":%d,\"snapshots_kept\":%d,\"current_snapshot\":%d}%n",
            t,
            before,
            countFiles(table),
            result.deletedDataFiles().size(),
            result.addedDataFiles().size(),
            snapshots,
            current == null ? -1 : current.snapshotId());
      }
    } finally {
      if (cat instanceof java.io.Closeable c) {
        c.close();
      }
    }
  }

  static int countFiles(Table table) throws Exception {
    int n = 0;
    try (var tasks = table.newScan().planFiles()) {
      for (var ignored : tasks) {
        n++;
      }
    }
    return n;
  }
}
