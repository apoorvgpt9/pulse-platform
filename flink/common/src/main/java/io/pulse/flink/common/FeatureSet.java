package io.pulse.flink.common;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The feature definitions (config/features/*.yaml), the single source of truth shared with the
 * Python offline reference (ADR 0025). The Flink jobs interpret these definitions; nothing about a
 * feature (window, filter, field, scale, order) is repeated in Java.
 */
public final class FeatureSet implements Serializable {
  private static final long serialVersionUID = 1L;
  private static final Pattern DURATION = Pattern.compile("(\\d+)(ms|s|m|h|d)");

  public String name;
  public int version;
  public Map<String, Visibility> visibility = new LinkedHashMap<>();
  public long lookbackSlackMs;
  public long timezoneOffsetMs;
  public List<Feature> features = new ArrayList<>();
  public List<WindowDef> windows = new ArrayList<>();
  public long eventBoundMs;
  public long eventIdleMs;
  public long ingestWallclockLagMs;
  public long ingestIdleMs;
  public long correctionHorizonMs;
  public long sessionRetentionMs;

  /** Visibility of one input topic in the ingest-time order (ADR 0029). */
  public static final class Visibility implements Serializable {
    private static final long serialVersionUID = 1L;
    public int rank;
    public long lagMs;
  }

  /** A request-time (point-in-time) feature. */
  public static final class Feature implements Serializable {
    private static final long serialVersionUID = 1L;
    public String name;
    public int version;
    public String entity;
    public String agg;
    public String source;
    public Map<String, String> where = new LinkedHashMap<>();
    public Map<String, String> numerator = new LinkedHashMap<>();
    public Map<String, Integer> codes = new LinkedHashMap<>();
    public List<String> of = new ArrayList<>();
    public long windowMs; // 0 = unbounded (everything visible with event time < t)
    public String field;
    public double scale = 1.0;
    public boolean exact = true;
    public int compression = 100;
  }

  /** A materialised event-time window. */
  public static final class WindowDef implements Serializable {
    private static final long serialVersionUID = 1L;
    public String name;
    public int version;
    public String source;
    public Map<String, String> where = new LinkedHashMap<>();
    public Map<String, String> numerator = new LinkedHashMap<>();
    public List<String> key = new ArrayList<>();
    public int salt; // 0 = no salting
    public String kind; // tumbling | sliding | session
    public long sizeMs;
    public long slideMs;
    public long gapMs;
    public String field;
    public String value; // count | sum | mean | ratio
    public long allowedLatenessMs;

    /** The window offset that aligns boundaries to local (IST) hours and days. */
    public long offsetMs(long timezoneOffsetMs) {
      long step = "sliding".equals(kind) ? slideMs : sizeMs;
      return step <= 0 ? 0 : Math.floorMod(timezoneOffsetMs, step);
    }
  }

  public String id() {
    return name + "@" + version;
  }

  public Visibility vis(String topic) {
    Visibility v = visibility.get(topic);
    if (v == null) {
      throw new IllegalArgumentException("no visibility rule for topic " + topic);
    }
    return v;
  }

  public List<Feature> featuresOf(String entity) {
    List<Feature> out = new ArrayList<>();
    for (Feature f : features) {
      if (f.entity.equals(entity)) {
        out.add(f);
      }
    }
    return out;
  }

  public int indexOf(String feature) {
    for (int i = 0; i < features.size(); i++) {
      if (features.get(i).name.equals(feature)) {
        return i;
      }
    }
    throw new IllegalArgumentException("unknown feature " + feature);
  }

  public WindowDef window(String windowName) {
    for (WindowDef w : windows) {
      if (w.name.equals(windowName)) {
        return w;
      }
    }
    throw new IllegalArgumentException("unknown window " + windowName);
  }

  // ------------------------------------------------------------------------------------ loading
  /** The definitions bundled into the job jar (copied from config/features at build time). */
  public static FeatureSet bundled(String file) {
    try (InputStream in = FeatureSet.class.getResourceAsStream("/features/" + file)) {
      if (in == null) {
        throw new IllegalArgumentException("feature definitions not bundled: /features/" + file);
      }
      return parse(in);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public static FeatureSet fromFile(Path p) {
    try (InputStream in = Files.newInputStream(p)) {
      return parse(in);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** {@code --features-file <path>} wins; otherwise the bundled {@code core.yaml}. */
  public static FeatureSet from(JobSettings s) {
    String file = s.get("features-file", "");
    return file.isEmpty()
        ? bundled(s.get("features-resource", "core.yaml"))
        : fromFile(Path.of(file));
  }

  public static FeatureSet parse(InputStream in) throws IOException {
    JsonNode root = new ObjectMapper(new YAMLFactory()).readTree(in);
    FeatureSet fs = new FeatureSet();
    fs.name = root.path("feature_set").asText();
    fs.version = root.path("version").asInt();
    for (Map.Entry<String, JsonNode> e : root.path("visibility").properties()) {
      Visibility v = new Visibility();
      v.rank = e.getValue().path("rank").asInt();
      v.lagMs = millis(e.getValue().path("lag").asText("0ms"));
      fs.visibility.put(e.getKey(), v);
    }
    fs.lookbackSlackMs = millis(root.path("lookback_slack").asText("0ms"));
    fs.timezoneOffsetMs = millis(root.path("timezone_offset").asText("0ms"));
    for (JsonNode n : root.path("features")) {
      Feature f = new Feature();
      f.name = n.path("name").asText();
      f.version = n.path("version").asInt(1);
      f.entity = n.path("entity").asText();
      f.agg = n.path("agg").asText();
      f.source = n.path("source").asText(null);
      f.where = strings(n.path("where"));
      f.numerator = strings(n.path("numerator"));
      for (Map.Entry<String, JsonNode> e : n.path("codes").properties()) {
        f.codes.put(e.getKey(), e.getValue().asInt());
      }
      n.path("of").forEach(x -> f.of.add(x.asText()));
      f.windowMs = n.has("window") ? millis(n.path("window").asText()) : 0;
      f.field = n.path("field").asText(null);
      f.scale = n.path("scale").asDouble(1.0);
      f.exact = n.path("exact").asBoolean(true);
      f.compression = n.path("sketch").path("compression").asInt(100);
      fs.features.add(f);
    }
    for (JsonNode n : root.path("windows")) {
      WindowDef w = new WindowDef();
      w.name = n.path("name").asText();
      w.version = n.path("version").asInt(1);
      w.source = n.path("source").asText();
      w.where = strings(n.path("where"));
      w.numerator = strings(n.path("numerator"));
      n.path("key").forEach(x -> w.key.add(x.asText()));
      w.salt = n.path("salt").asInt(0);
      JsonNode win = n.path("window");
      w.kind = win.path("kind").asText();
      w.sizeMs = win.has("size") ? millis(win.path("size").asText()) : 0;
      w.slideMs = win.has("slide") ? millis(win.path("slide").asText()) : 0;
      w.gapMs = win.has("gap") ? millis(win.path("gap").asText()) : 0;
      w.field = n.path("field").asText(null);
      w.value = n.path("value").asText();
      w.allowedLatenessMs = millis(n.path("allowed_lateness").asText("0ms"));
      fs.windows.add(w);
    }
    JsonNode wm = root.path("watermarks");
    fs.eventBoundMs = millis(wm.path("event").path("bound").asText("0ms"));
    fs.eventIdleMs = millis(wm.path("event").path("idle_after").asText("0ms"));
    fs.ingestWallclockLagMs = millis(wm.path("ingest").path("wallclock_lag").asText("0ms"));
    fs.ingestIdleMs = millis(wm.path("ingest").path("idle_after").asText("0ms"));
    fs.correctionHorizonMs = millis(root.path("corrections").path("horizon").asText("0ms"));
    fs.sessionRetentionMs =
        millis(root.path("corrections").path("session_retention").asText("0ms"));
    return fs;
  }

  private static Map<String, String> strings(JsonNode n) {
    Map<String, String> m = new LinkedHashMap<>();
    for (Map.Entry<String, JsonNode> e : n.properties()) {
      m.put(e.getKey(), e.getValue().asText());
    }
    return m;
  }

  /** "250ms", "7m", "5h30m", "30d" -> milliseconds. */
  public static long millis(String text) {
    Matcher m = DURATION.matcher(text.trim());
    long total = 0;
    int end = 0;
    while (m.find()) {
      if (m.start() != end) {
        throw new IllegalArgumentException("bad duration: " + text);
      }
      long n = Long.parseLong(m.group(1));
      total +=
          switch (m.group(2)) {
            case "ms" -> n;
            case "s" -> n * 1000L;
            case "m" -> n * 60_000L;
            case "h" -> n * 3_600_000L;
            default -> n * 86_400_000L;
          };
      end = m.end();
    }
    if (end != text.trim().length() || end == 0) {
      throw new IllegalArgumentException("bad duration: " + text);
    }
    return total;
  }
}
