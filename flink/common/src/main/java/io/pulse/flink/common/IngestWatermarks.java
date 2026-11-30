package io.pulse.flink.common;

import java.io.Serializable;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.util.clock.RelativeClock;

/**
 * Watermarks in the ingest-time ("visibility") domain of ADR 0029, generated per Kafka partition.
 *
 * <p>Each record's timestamp is its Kafka {@code LogAppendTime} plus its topic's visibility lag, so
 * the watermark says "every record that became visible at or before W has arrived". A busy
 * partition's watermark follows its records (LogAppendTime only grows within a partition). A
 * caught-up partition must not hold the others back, and it cannot simply be declared idle (a
 * request needs to know the partition really had nothing before it). So once it has delivered
 * nothing for {@code idleAfterMs} of <em>input-active</em> time (the clock pauses under
 * backpressure, so a slow job is not mistaken for a quiet partition), it is assumed complete up to
 * {@code now - wallclockLagMs}: anything appended later carries a later LogAppendTime.
 *
 * <p>That assumption is only made for a partition that was <em>caught up</em>: its last record was
 * fresh (read within {@code freshMs} of its LogAppendTime). A partition whose last record was old
 * is working through a backlog and merely waiting its turn in the fetcher; advancing it with the
 * wall clock would turn its backlog into late data (a catch-up after downtime, or an unpaced
 * replay, did exactly that before this rule). A partition that has never delivered a record
 * advances only after {@code neverSeenIdleMs}. A failed assumption is a "late visibility
 * exception", counted and logged. Wall-clock advance is for live processing only; a bounded replay
 * or backfill turns it off.
 */
public final class IngestWatermarks<T> implements WatermarkGenerator<T> {
  private final long lagMs;
  private final long wallclockLagMs;
  private final long idleAfterMs;
  private final boolean wallclockAdvance;
  private final RelativeClock activity;
  private final WallClock wall;
  private final long freshMs;
  private final long neverSeenIdleMs;
  private long maxTs = Long.MIN_VALUE;
  private long lastEventActiveMs;
  private boolean lastFresh;
  private long emitted = Long.MIN_VALUE;

  /**
   * How recent (wall clock minus LogAppendTime) a record must be to show its partition caught up.
   */
  public static final long FRESH_MS = 2_000;

  /** Silence before a partition that never delivered anything is assumed empty. */
  public static final long NEVER_SEEN_IDLE_MS = 5_000;

  /** Wall-clock source (a seam for tests). */
  public interface WallClock extends Serializable {
    long now();
  }

  public IngestWatermarks(
      long lagMs,
      long wallclockLagMs,
      long idleAfterMs,
      boolean wallclockAdvance,
      RelativeClock activity,
      WallClock wall) {
    this.lagMs = lagMs;
    this.wallclockLagMs = wallclockLagMs;
    this.idleAfterMs = idleAfterMs;
    this.wallclockAdvance = wallclockAdvance;
    this.activity = activity;
    this.wall = wall;
    this.freshMs = FRESH_MS;
    this.neverSeenIdleMs = NEVER_SEEN_IDLE_MS;
    this.lastEventActiveMs = activity.relativeTimeMillis();
  }

  /** A supplier for {@code WatermarkStrategy.forGenerator(...)}. */
  public static <T> WatermarkGeneratorSupplier<T> supplier(
      long lagMs, long wallclockLagMs, long idleAfterMs, boolean wallclockAdvance) {
    return ctx ->
        new IngestWatermarks<>(
            lagMs,
            wallclockLagMs,
            idleAfterMs,
            wallclockAdvance,
            ctx.getInputActivityClock(),
            System::currentTimeMillis);
  }

  @Override
  public void onEvent(T event, long timestamp, WatermarkOutput output) {
    maxTs = Math.max(maxTs, timestamp);
    lastEventActiveMs = activity.relativeTimeMillis();
    lastFresh = wall.now() - (timestamp - lagMs) <= freshMs; // timestamp = ingest + lag
  }

  @Override
  public void onPeriodicEmit(WatermarkOutput output) {
    boolean seen = maxTs != Long.MIN_VALUE;
    long wm = seen ? maxTs - 1 : Long.MIN_VALUE;
    long silent = activity.relativeTimeMillis() - lastEventActiveMs;
    boolean caughtUp = seen ? lastFresh && silent >= idleAfterMs : silent >= neverSeenIdleMs;
    if (wallclockAdvance && caughtUp) {
      wm = Math.max(wm, wall.now() - wallclockLagMs + lagMs - 1);
    }
    if (wm > emitted) {
      emitted = wm;
      output.emitWatermark(new Watermark(wm));
    }
  }
}
