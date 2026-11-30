package io.pulse.flink.common;

import java.io.Serializable;

/**
 * A clock abstraction so that every time-dependent decision in a job can be driven by a fake clock
 * in tests. Production code uses {@link #system()}.
 */
@FunctionalInterface
public interface PulseClock extends Serializable {

  /** Current time in epoch milliseconds. */
  long nowMillis();

  /** The wall clock. */
  static PulseClock system() {
    return System::currentTimeMillis;
  }
}
