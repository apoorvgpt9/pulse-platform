package io.pulse.flink.features.windows;

import io.pulse.flink.common.FeatureSet.WindowDef;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.util.OutputTag;

/**
 * Sits directly in front of the window operator (chained, so it sees the same watermarks) and
 * decides which events the window operator must not see.
 *
 * <ul>
 *   <li>Every event is stamped with the watermark at arrival (the corrector orders by it).
 *   <li>Tumbling and sliding windows: an event that is too late for some of its windows (purged:
 *       end + allowed lateness passed) goes to the late side output for exactly those windows.
 *       Flink's window operator would drop a sliding-window event silently from its purged windows
 *       while adding it to the open ones, and sends to its own side output only events late for all
 *       of them.
 *   <li>After a restore the watermark starts again from nothing (Flink does not checkpoint it), so
 *       the window operator would accept a very late event as on time and rebuild a window it had
 *       already purged, with only the new events in it. The router therefore keeps the highest
 *       watermark it has seen in operator state and treats windows purged before the savepoint as
 *       purged: such events are diverted, whole, to the corrector (which adds them to the published
 *       value, so diversion is always safe).
 *   <li>Session windows merge, so the window operator's own late side output catches their late
 *       events; only the restore case above is diverted here.
 * </ul>
 */
public class Router extends AbstractStreamOperator<WinIn>
    implements OneInputStreamOperator<WinIn, WinIn> {
  private static final long serialVersionUID = 1L;
  public static final OutputTag<WinIn> LATE =
      new OutputTag<>("late-events", TypeInformation.of(WinIn.class));

  private final WindowDef def;
  private final long tzOffsetMs;
  private final boolean merging;

  private transient long current; // the watermark the window operator has now
  private transient long restored; // the highest watermark before the last restore
  private transient ListState<Long> saved;

  public Router(WindowDef def, long tzOffsetMs) {
    this.def = def;
    this.tzOffsetMs = tzOffsetMs;
    this.merging = "session".equals(def.kind);
  }

  @Override
  public void initializeState(StateInitializationContext context) throws Exception {
    super.initializeState(context);
    current = Long.MIN_VALUE;
    restored = Long.MIN_VALUE;
    // union state: after rescaling every subtask sees every old subtask's value; the highest is
    // safe
    saved =
        context
            .getOperatorStateStore()
            .getUnionListState(new ListStateDescriptor<>("router-watermark", Types.LONG));
    for (Long w : saved.get()) {
      restored = Math.max(restored, w);
    }
  }

  @Override
  public void snapshotState(StateSnapshotContext context) throws Exception {
    super.snapshotState(context);
    saved.update(List.of(Math.max(current, restored)));
  }

  @Override
  public void processWatermark(Watermark mark) throws Exception {
    current = Math.max(current, mark.getTimestamp());
    super.processWatermark(mark);
  }

  @Override
  public void processElement(StreamRecord<WinIn> rec) throws Exception {
    WinIn e = rec.getValue();
    long wm = Math.max(current, restored);
    e.wmAtArrival = wm;
    boolean afterRestore = restored > current;
    if (merging) {
      // the event's own session window purged before the restore: Flink no longer knows that
      // session
      if (afterRestore && e.ts + def.gapMs - 1 <= restored) {
        output.collect(LATE, new StreamRecord<>(e.copy(), rec.getTimestamp()));
        return;
      }
      output.collect(rec);
      return;
    }
    List<Long> starts = WindowMath.starts(def, tzOffsetMs, e.ts);
    List<Long> dead = new ArrayList<>();
    for (long start : starts) {
      if (start + def.sizeMs - 1 + def.allowedLatenessMs <= wm) {
        dead.add(start);
      }
    }
    if (dead.isEmpty()) {
      output.collect(rec);
      return;
    }
    WinIn late = e.copy();
    if (dead.size() == starts.size() || afterRestore) {
      // fully late, or a restore made Flink's own view unreliable: the corrector takes all windows
      late.deadStarts = starts.stream().mapToLong(Long::longValue).toArray();
      output.collect(LATE, new StreamRecord<>(late, rec.getTimestamp()));
      return;
    }
    late.deadStarts = dead.stream().mapToLong(Long::longValue).toArray();
    output.collect(LATE, new StreamRecord<>(late, rec.getTimestamp()));
    output.collect(rec); // the open windows still take it inside Flink
  }
}
