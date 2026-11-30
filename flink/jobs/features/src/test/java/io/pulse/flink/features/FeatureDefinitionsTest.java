package io.pulse.flink.features;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.pulse.flink.common.FeatureSet;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;

class FeatureDefinitionsTest {
  @Test
  void durationsParse() {
    assertThat(FeatureSet.millis("250ms")).isEqualTo(250);
    assertThat(FeatureSet.millis("7m")).isEqualTo(420_000);
    assertThat(FeatureSet.millis("5h30m")).isEqualTo(19_800_000);
    assertThat(FeatureSet.millis("365d")).isEqualTo(365L * 86_400_000L);
    assertThatThrownBy(() -> FeatureSet.millis("7 minutes"))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void bundledCoreDefinitionsAreComplete() {
    FeatureSet fs = FeatureSet.bundled("core.yaml");
    assertThat(fs.id()).isEqualTo("core@1");
    Set<String> names = new HashSet<>();
    for (FeatureSet.Feature f : fs.features) {
      assertThat(names.add(f.name)).as("unique feature names").isTrue();
      if (f.source != null) {
        assertThat(fs.visibility).containsKey(f.source);
      }
      // every aggregation the YAML names is one the engine implements
      assertThat(f.agg)
          .isIn(
              "count",
              "sum",
              "mean",
              "ratio",
              "open_stays",
              "distinct_others",
              "median",
              "days_since",
              "field",
              "code",
              "room_over_cap",
              "si_ratio",
              "ratio_of",
              "deviation");
    }
    assertThat(fs.vis("decisions").lagMs).isEqualTo(30_000);
    assertThat(fs.vis("preauth.validated").rank).isEqualTo(2);
    assertThat(fs.windows).extracting(w -> w.kind).contains("tumbling", "sliding", "session");
    assertThat(fs.window("hospital_interim_billed_1h").salt).isEqualTo(4);
    // IST alignment: hourly windows start at :30 UTC
    assertThat(fs.window("hospital_requests_1h").offsetMs(fs.timezoneOffsetMs))
        .isEqualTo(30 * 60_000L);
    assertThat(fs.correctionHorizonMs).isGreaterThan(6 * 3_600_000L);
  }
}
