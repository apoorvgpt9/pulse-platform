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
 * request needs to know the partition really had nothing before it): once it has delivered nothing
 * for {@code idleAfterMs} of <em>input-active</em> time (the clock pauses under backpressure, so a
 * slow job is not mistaken for a quiet partition), it is assumed complete up to {@code now -
 * wallclockLagMs}: anything appended later carries a later LogAppendTime. That assumption is what a
 * "late visibility exception" counts when it fails. Wall-clock advance is for live processing only;
 * a bounded replay or backfill turns it off and advances on data alone.
 */
public final class IngestWatermarks<T> implements WatermarkGenerator<T> {
  private final long lagMs;
  private final long wallclockLagMs;
  private final long idleAfterMs;
  private final boolean wallclockAdvance;
  private final RelativeClock activity;
  private final WallClock wall;
  private long maxTs = Long.MIN_VALUE;
  private long lastEventActiveMs;
  private long emitted = Long.MIN_VALUE;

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
  }

  @Override
  public void onPeriodicEmit(WatermarkOutput output) {
    long wm = maxTs == Long.MIN_VALUE ? Long.MIN_VALUE : maxTs - 1;
    if (wallclockAdvance && activity.relativeTimeMillis() - lastEventActiveMs >= idleAfterMs) {
      wm = Math.max(wm, wall.now() - wallclockLagMs + lagMs - 1);
    }
    if (wm > emitted) {
      emitted = wm;
      output.emitWatermark(new Watermark(wm));
    }
  }
}
