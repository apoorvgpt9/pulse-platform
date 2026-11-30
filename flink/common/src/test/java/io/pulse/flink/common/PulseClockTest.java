package io.pulse.flink.common;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class PulseClockTest {

  @Test
  void systemClockIsCloseToNow() {
    long before = System.currentTimeMillis();
    long now = PulseClock.system().nowMillis();
    assertThat(now).isBetween(before, System.currentTimeMillis());
  }

  @Test
  void fakeClockIsDeterministic() {
    PulseClock fake = () -> 42L;
    assertThat(fake.nowMillis()).isEqualTo(42L);
  }
}
