"""The generator engine: plans -> one stream of messages ordered by delivery time, plus ground truth.

Time model for every message:

- ``true_time``: when it really happened (truth only, never sent);
- ``event_time``: the producer's clock, ``true_time + skew(hospital)`` for hospital systems (+/- 5 min);
- ``deliver_at``: when the integration hub hands it to Kafka. ``true_time`` + network latency, plus a hold-back
  for reordered messages, or the end of a hospital outage (a late batch, up to 6 h late). In file mode it is
  the simulated ingest time; in Kafka mode the broker's ``LogAppendTime`` replaces it.

Messages are emitted in ``(deliver_at, stream, event_id, copy)`` order, which is a pure function of the
seed and profile. A heap merges admissions (processed in admission order), lazily generated 6-hour chunks
of stay events, policy and provider changes, and investigation outcomes.
"""

from __future__ import annotations

import heapq
import math
import random
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from typing import Any

from pulse.generator import catalog
from pulse.generator.catalog import Kind, Room
from pulse.generator.policy_admin import PolicyAdmin
from pulse.generator.rng import prng, stable_id, stable_uuid, trace_id
from pulse.generator.scenario import Admission, Planner, ProviderChange, expected_los_hours
from pulse.generator.world import DAY_MS, HOUR_MS, MINUTE_MS, World

STREAMS = ("policy.changes", "provider.status", "preauth.requested", "stay.events", "investigation.outcomes")
RANK = {s: i for i, s in enumerate(STREAMS)}
CHUNK_MS = 30 * MINUTE_MS  # small chunks: a live window wastes at most one chunk per in-hospital patient
MONTH_MS = int(30.44 * DAY_MS)
STAY_TYPES = ("ROOM_TRANSFER", "INTERIM_BILL", "PHARMACY_DISPENSE", "OT_LOG", "DISCHARGE_INTENT", "VITALS")

# What a stay needs to keep generating events: compact, because at 10x peak the census holds ~1.3 M of these.
# (admission_id, member_token, hospital, admitted_at, discharged_at, base_cost_paise, room, surgical)
StayPlan = tuple[str, str, int, int, int, int, int, bool]


@dataclass(slots=True)
class Message:
    deliver_at: int
    stream: str
    key: str
    value: dict[str, Any]
    true_time: int
    copy: int = 0
    meta: dict[str, Any] | None = None  # ground-truth facts for requests (never sent)

    @property
    def event_id(self) -> str:
        v = self.value
        return str(v.get("event_id") or v.get("action_id") or v.get("row_key"))


@dataclass
class Window:
    start_day: int  # first emitted day, relative to the world anchor
    days: int
    warm_days: int = 10  # admissions starting this many days earlier contribute their in-window events
    start_ms: int | None = None  # optional sub-day window (live mode: "now" .. now + duration)
    end_ms: int | None = None
    intensity: float = 1.0
    flat_peak: bool = False


@dataclass
class GroundTruth:
    """Collects one row per request (and per labelled admission) as messages are emitted."""

    requests: dict[str, dict[str, Any]] = field(default_factory=dict)
    admissions: dict[str, dict[str, Any]] = field(default_factory=dict)


class Engine:
    def __init__(self, world: World, window: Window, truth: GroundTruth | None = None) -> None:
        self.w = world
        self.window = window
        self.period = range(window.start_day - window.warm_days, window.start_day + window.days)
        self.start_ms = window.start_ms if window.start_ms is not None else world.day_start_ms(window.start_day)
        self.end_ms = window.end_ms if window.end_ms is not None else world.day_start_ms(window.start_day + window.days)
        self.pl = Planner(world, self.period, intensity=window.intensity, flat_peak=window.flat_peak)
        self.truth = truth if truth is not None else GroundTruth()
        # nothing can be delivered more than this long after it happened (outage <= 6 h, plus flush and hold-back)
        self.max_delay_ms = int(world.profile.messiness.outage_hours[1] * HOUR_MS) + HOUR_MS
        self.keep_from_ms = self.start_ms - self.max_delay_ms  # earlier happenings cannot reach the window
        joiners = {m: d for d, ms in self.pl.joiners_by_day.items() for m in ms}
        self.admin = PolicyAdmin(world, joiners)
        self.pl.campaigns(self.period)  # plans the planted backdated endorsements too
        self._policy_changes = sorted(
            [*(c for d in self.period for c in self.pl.policy_changes(d)), *self.pl.planted_changes],
            key=lambda c: (c.commit_ms, c.seq, c.policy),
        )
        for pc in self._policy_changes:  # final knowledge, for the ground truth
            self.admin.apply(pc)
        self._provider = sorted(
            (c for d in self.period for c in self.pl.provider_changes(d)), key=lambda c: (c.effective_ms, c.seq)
        )
        self._provider_by_h: dict[int, list[ProviderChange]] = {}
        for prc in self._provider:
            self._provider_by_h.setdefault(prc.hospital, []).append(prc)
        self._outages: dict[tuple[int, int], tuple[int, int] | None] = {}
        m = world.profile.messiness
        self._lat_mu = math.log(max(m.delivery_latency_ms_median, 1))
        # calibrate the filler stay-event rate (VITALS, PHARMACY) to the profile's daily volume
        los = expected_los_hours()
        # per-patient rate from the *base* profile: intensity scales the census, not each patient's events
        adm = world.profile.admissions_per_day()
        fixed = los / 24 + 0.45 + 1 + 0.15  # interim bills, OT log (surgical share), discharge intent, transfers
        self.filler_per_hour = max((world.profile.stay_events_per_day / max(adm, 1e-9) - fixed) / los, 0.0)

    # ------------------------------------------------------------------ messiness
    def _outage(self, day: int, h: int) -> tuple[int, int] | None:
        k = (day, h)
        if k not in self._outages:
            self._outages[k] = self.pl.outage(day, h)
        return self._outages[k]

    def _outage_end(self, h: int, t: int) -> int | None:
        day = (t - self.w.anchor_ms) // DAY_MS
        for d in (day, day - 1):
            o = self._outage(int(d), h)
            if o and o[0] <= t < o[1]:
                return o[1]
        return None

    def _deliver_one(self, rng: random.Random, h: int, t: int) -> int:
        m = self.w.profile.messiness
        d = t + rng.lognormvariate(self._lat_mu, 0.6)
        if rng.random() < m.reorder_probability:
            d += rng.uniform(0, m.reorder_max_delay_seconds * 1000)
        end = self._outage_end(h, t)
        if end is not None:
            d = max(d, end + rng.uniform(0, 60_000))  # the batch flushes over about a minute
        return int(d)

    # ------------------------------------------------------------------ requests
    def _requests(self, a: Admission) -> list[Message]:
        """The admission's pre-auth requests that can land in the window (others are never built)."""
        w = self.w
        r = prng(w.seed, "requests", a.admission_id)
        initial_t = a.admitted_at + int(r.uniform(5, 60) * MINUTE_MS)
        plan: list[tuple[str, int, int]] = [("INITIAL", initial_t, a.base_cost_paise)]
        plan += [("ENHANCEMENT", t, amt) for t, amt in a.enhancements]
        plan.append(("DISCHARGE", a.discharged_at - int(r.uniform(30, 120) * MINUTE_MS), a.discharge_cost_paise))
        out: list[Message] = []
        m = w.profile.messiness
        for i, (rtype, true_t0, cost) in enumerate(plan):
            true_t = max(true_t0, a.admitted_at)
            if not (self.keep_from_ms <= true_t < self.end_ms):
                continue
            rid = "R-" + stable_id(w.seed, a.admission_id, rtype, i, n=12)
            rr = prng(w.seed, "request", rid)  # per request: skipping one never changes another
            value: dict[str, Any] = {
                "event_id": stable_uuid(w.seed, "preauth", rid),
                "request_id": rid,
                "admission_id": a.admission_id,
                "request_type": rtype,
                "member_token": w.member_token(a.member),
                "policy_id": w.policy_id(a.policy),
                "hospital_id": w.hospital_id(a.hospital),
                "hospital_city": catalog.CITIES[int(w.hospital_city[a.hospital])].name,
                "doctor_id": w.doctor_id(a.hospital, a.doctor),
                "diagnosis_code": a.diagnosis,
                "procedure_code": a.procedure.code,
                "room_category": Room(a.room).name,
                "estimated_cost_paise": int(cost),
                "contact_phone_token": a.phone_token,
                "contact_address_token": a.address_token,
                "event_time": true_t + int(w.hospital_skew_ms[a.hospital]),
                "trace_id": trace_id(w.seed, rid),
            }
            meta = {
                "pattern": a.pattern,
                "tags": ",".join(a.tags),
                "planted_change_recorded_at": a.planted_change_recorded_at,
                **self._facts(a, value),
            }
            d0 = self._deliver_one(rr, a.hospital, true_t)
            key = str(value["member_token"])
            out.append(Message(d0, "preauth.requested", key, value, true_t, 0, meta))
            if rr.random() < m.duplicate_probability:  # retry storm: the same message re-sent
                d = d0
                for c in range(1, rr.randint(1, m.duplicate_max_extra_copies) + 1):
                    d += int(rr.uniform(500, 20_000))
                    out.append(Message(d, "preauth.requested", key, value, true_t, c, meta))
        return out

    def _facts(self, a: Admission, v: dict[str, Any]) -> dict[str, Any]:
        """What the eligibility rules *should* conclude with final knowledge (the ground truth)."""
        t = int(v["event_time"])
        pv = self.admin.policy_at(a.policy, t)
        mv = self.admin.member_at(a.member, t)
        dx = catalog.DIAGNOSIS_BY_CODE[a.diagnosis]
        covered_from = mv.covered_from_ms if mv else None
        covered = mv is not None and mv.status == "ACTIVE" and mv.covered_from_ms <= t
        active = pv.status == "ACTIVE" and pv.start_ms <= t
        ped_bit = next((i for i, d in enumerate(catalog.DIAGNOSES) if d.code == a.diagnosis), -1)
        has_ped = ped_bit >= 0 and dx.chronic and bool(int(self.w.member_ped[a.member]) >> ped_bit & 1)
        cf = covered_from if covered_from is not None else t
        initial_ok = dx.accident or t >= cf + catalog.INITIAL_WAITING_DAYS * DAY_MS
        ped_ok = (not has_ped) or t >= cf + catalog.PED_WAITING_MONTHS * MONTH_MS
        specific_ok = t >= cf + a.procedure.specific_waiting_months * MONTH_MS
        status = "ACTIVE"
        for c in self._provider_by_h.get(a.hospital, []):
            if c.effective_ms <= t:
                status = c.status
        room = Room[v["room_category"]]
        remaining = pv.sum_insured_paise - pv.si_utilised_paise
        if not (covered and active):
            outcome = "REJECT_NOT_COVERED"
        elif status != "ACTIVE":
            outcome = "REJECT_NOT_IN_NETWORK"
        elif not (initial_ok and ped_ok and specific_ok):
            outcome = "REJECT_WAITING_PERIOD"
        else:
            outcome = "ELIGIBLE"
        return {
            "member_covered": covered,
            "policy_active": active,
            "hospital_in_network": status == "ACTIVE",
            "initial_waiting_ok": initial_ok,
            "ped_waiting_ok": ped_ok,
            "specific_waiting_ok": specific_ok,
            "room_within_cap": room == Room.ICU or room <= Room(pv.room_cap),
            "si_remaining_paise": int(remaining),
            "si_sufficient": int(v["estimated_cost_paise"]) <= remaining,
            "policy_version_no": pv.version_no,
            "expected_rule_outcome": outcome,
        }

    # ------------------------------------------------------------------ stay events (lazy 6-hour chunks)
    def stay_plan(self, a: Admission) -> StayPlan:
        w = self.w
        surgical = a.procedure.kind == Kind.SURGICAL
        return (a.admission_id, w.member_token(a.member), a.hospital, a.admitted_at, a.discharged_at,
                a.base_cost_paise, int(a.room), surgical)  # fmt: skip

    def _fixed_in(self, sp: StayPlan, lo: int, hi: int) -> list[tuple[int, str, int, str | None]]:
        """Interim bills, OT log, room transfer and discharge intent that fall in [lo, hi).

        Each comes from its own generator, consulted only when the event's possible time range meets the
        interval, so the stay is the same world whatever window is generated, and cheap to produce.
        """
        w = self.w
        adm_id, _tok, _h, admitted, discharged, base_cost, room, surgical = sp
        out: list[tuple[int, str, int, str | None]] = []
        los_ms = discharged - admitted
        per_day = base_cost / max(los_ms / DAY_MS, 0.5)
        j0 = max(1, -(-(lo - admitted) // DAY_MS))
        j = j0
        while admitted + j * DAY_MS < min(hi, discharged):
            out.append(
                (
                    admitted + j * DAY_MS,
                    "INTERIM_BILL",
                    int(per_day * prng(w.seed, "bill", adm_id, j).lognormvariate(0, 0.2)),
                    None,
                )
            )
            j += 1
        if surgical and admitted + 2 * HOUR_MS < hi and admitted + 20 * HOUR_MS >= lo:
            t = admitted + int(prng(w.seed, "ot", adm_id).uniform(2, 20) * HOUR_MS)
            if lo <= t < hi and t < discharged:
                out.append((t, "OT_LOG", 0, None))
        if admitted + int(0.1 * los_ms) < hi and admitted + int(0.9 * los_ms) >= lo:
            r = prng(w.seed, "transfer", adm_id)
            if r.random() < 0.15:
                t = admitted + int(r.uniform(0.1, 0.9) * los_ms)
                new_room = Room(min(room + 1, int(Room.ICU))) if r.random() < 0.5 else Room.GENERAL
                if lo <= t < hi:
                    out.append((t, "ROOM_TRANSFER", 0, new_room.name))
        if discharged - 4 * HOUR_MS < hi and discharged - HOUR_MS >= lo:
            t = discharged - int(prng(w.seed, "discharge-intent", adm_id).uniform(1, 4) * HOUR_MS)
            if lo <= t < hi and t >= admitted:
                out.append((t, "DISCHARGE_INTENT", 0, None))
        return out

    def lookback_ms(self, h: int) -> int:
        """How far before the window a hospital's events can still be delivered into it."""
        lo = self.start_ms - self.max_delay_ms
        day = (self.start_ms - self.w.anchor_ms) // DAY_MS
        for d in (day - 1, day):
            o = self._outage(int(d), h)
            if o and o[1] > lo and o[0] < self.start_ms:
                return self.max_delay_ms  # an outage can hold events back for hours
        m = self.w.profile.messiness
        return (m.reorder_max_delay_seconds + 180) * 1000  # otherwise: hold-back plus a latency margin

    def _stay_chunk(self, sp: StayPlan, i: int) -> list[Message]:
        w = self.w
        adm_id, token, h, admitted, discharged, _cost, _room, _surg = sp
        c0 = admitted + i * CHUNK_MS
        c1 = min(c0 + CHUNK_MS, discharged)
        if c0 >= c1:
            return []
        r = prng(w.seed, "stay", adm_id, i)
        rate_per_ms = self.filler_per_hour / HOUR_MS
        evs: list[tuple[int, str, int, str | None]] = []
        if rate_per_ms > 0:
            t = float(c0)
            while True:  # a Poisson process: exponential gaps
                t += r.expovariate(rate_per_ms)
                if t >= c1:
                    break
                if r.random() < 0.55:
                    evs.append((int(t), "VITALS", 0, None))
                else:
                    evs.append((int(t), "PHARMACY_DISPENSE", r.randrange(200, 6000) * 100, None))
        evs += self._fixed_in(sp, c0, c1)
        evs.sort(key=lambda e: (e[0], e[1]))
        hid = w.hospital_id(h)
        skew = int(w.hospital_skew_ms[h])
        m = w.profile.messiness
        # outage windows that can cover this chunk (an outage lasts <= 6 h, so today's and yesterday's)
        day = (c0 - w.anchor_ms) // DAY_MS
        windows = [o for d in (day - 1, day, day + 1) if (o := self._outage(int(d), h))]
        # ids: one hash per chunk, then a counter (cheap, still unique and deterministic)
        base = stable_id(w.seed, "stay", adm_id, i, n=16)
        out: list[Message] = []
        for j, (t, etype, amt, room) in enumerate(evs):
            d = t + r.lognormvariate(self._lat_mu, 0.6)
            if r.random() < m.reorder_probability:
                d += r.uniform(0, m.reorder_max_delay_seconds * 1000)
            for o0, o1 in windows:
                if o0 <= t < o1:
                    d = max(d, o1 + r.uniform(0, 60_000))
            tail = f"{j:04x}"
            value = {
                "event_id": f"{base[:8]}-{base[8:12]}-5{base[13:16]}-{base[16:20]}-{base[20:28]}{tail}",
                "admission_id": adm_id,
                "member_token": token,
                "hospital_id": hid,
                "event_type": etype,
                "amount_paise": int(amt),
                "room_category": room,
                "event_time": t + skew,
                "trace_id": base[:28] + tail,
            }
            out.append(Message(int(d), "stay.events", token, value, t, 0))
        return out

    # ------------------------------------------------------------------ labels
    def _label(self, a: Admission, initial: Message) -> Message | None:
        w, lb = self.w, self.w.profile.labels
        r = prng(w.seed, "label", a.admission_id)
        fraud = a.pattern is not None
        investigated = r.random() < (lb.investigated_fraud_probability if fraud else lb.investigated_clean_probability)
        decided = initial.true_time + int(r.uniform(*lb.delay_days) * DAY_MS)
        verdict = None
        if investigated:
            verdict = (
                "INCONCLUSIVE"
                if r.random() < lb.inconclusive_probability
                else ("FRAUD_CONFIRMED" if fraud else "NOT_FRAUD")
            )
        self.truth.admissions[a.admission_id] = {
            "admission_id": a.admission_id,
            "initial_request_id": initial.value["request_id"],
            "member_token": initial.value["member_token"],
            "hospital_id": initial.value["hospital_id"],
            "is_fraud": fraud,
            "pattern": a.pattern,
            "investigated": investigated,
            "verdict": verdict,
            "label_available_at": decided if investigated else None,
            "admitted_at": a.admitted_at,
            "discharged_at": a.discharged_at,
            "has_stay_events": a.stay_events,
        }
        if verdict is None:
            return None
        value = {
            "event_id": stable_uuid(w.seed, "label", a.admission_id),
            "case_id": "C-" + stable_id(w.seed, "case", a.admission_id, n=10),
            "request_id": initial.value["request_id"],
            "admission_id": a.admission_id,
            "member_token": initial.value["member_token"],
            "outcome": verdict,
            "pattern": a.pattern if verdict == "FRAUD_CONFIRMED" else None,
            "event_time": decided,
            "trace_id": trace_id(w.seed, "label", a.admission_id),
        }
        return Message(
            decided + int(r.uniform(50, 500)), "investigation.outcomes", str(value["member_token"]), value, decided
        )

    # ------------------------------------------------------------------ changes
    def _change_messages(self) -> list[Message]:
        w = self.w
        out: list[Message] = []
        for k, (recorded, table, row) in enumerate(self.admin.emitted):
            key = str(row.get("policy_id") if table == "policy_versions" else row["member_token"])
            value = {
                "row_key": f"{table}:{key}:{row['version_no']}",
                "table": table,
                "op": "c",
                "ts_ms": recorded,
                "row": row,
            }
            out.append(Message(recorded + 300 + k % 500, "policy.changes", key, value, recorded))
        for c in self._provider:
            value = {
                "event_id": stable_uuid(w.seed, "provider", c.hospital, c.effective_ms, c.status),
                "hospital_id": w.hospital_id(c.hospital),
                "status": c.status,
                "reason_code": c.reason,
                "effective_from": c.effective_ms,
                "event_time": c.effective_ms,
                "trace_id": trace_id(w.seed, "provider", c.hospital, c.effective_ms),
            }
            # changes from before the window are history the topic still holds (30-day retention): deliver
            # them first thing in the window so consumers start from the current network state
            deliver = max(c.effective_ms + 150, self.start_ms + c.seq)
            out.append(Message(deliver, "provider.status", str(value["hospital_id"]), value, c.effective_ms))
        return out

    # ------------------------------------------------------------------ the merge
    def messages(self, on_emit: Callable[[Message], None] | None = None) -> Iterator[Message]:
        heap: list[tuple[int, int, str, int, int, Any]] = []
        uniq = 0

        def push_msg(m: Message) -> None:
            nonlocal uniq
            if m.deliver_at >= self.end_ms:
                return  # would be delivered after the window: never hold it
            uniq += 1
            heapq.heappush(heap, (m.deliver_at, RANK[m.stream], m.event_id, m.copy, uniq, m))

        def push_chunk(t: int, sp: StayPlan, i: int) -> None:
            nonlocal uniq
            uniq += 1
            heapq.heappush(heap, (t, -1, sp[0], i, uniq, sp))

        for m in self._change_messages():
            push_msg(m)

        def drain(until: int) -> Iterator[Message]:
            while heap and heap[0][0] < until:
                t, rank, _eid, idx, _u, item = heapq.heappop(heap)
                if rank == -1:  # time to generate the next 6 hours of this stay
                    sp: StayPlan = item
                    for m in self._stay_chunk(sp, idx):
                        push_msg(m)
                    nxt = sp[3] + (idx + 1) * CHUNK_MS
                    if nxt < sp[4] and nxt < self.end_ms:
                        push_chunk(nxt, sp, idx + 1)
                    continue
                if t < self.start_ms:
                    continue  # warm-up: delivered before the window
                self._record(item)
                if on_emit:
                    on_emit(item)
                yield item

        for day in self.period:
            for a in self.pl.day_admissions(day, self.period, keep_from_ms=self.keep_from_ms - self.max_delay_ms):
                yield from drain(a.admitted_at)
                if a.discharged_at + self.max_delay_ms < self.start_ms or a.admitted_at >= self.end_ms:
                    continue  # cannot contribute anything to the window
                reqs = self._requests(a)
                for m in reqs:
                    push_msg(m)
                initial = next((m for m in reqs if m.value["request_type"] == "INITIAL" and m.copy == 0), None)
                if initial is not None and initial.deliver_at >= self.start_ms:
                    lab = self._label(a, initial)
                    if lab is not None:
                        push_msg(lab)
                lo = self.start_ms - self.lookback_ms(a.hospital)
                if a.stay_events and a.discharged_at > lo:
                    first = max(0, int((lo - a.admitted_at) // CHUNK_MS))
                    t0 = a.admitted_at + first * CHUNK_MS
                    if t0 < self.end_ms:
                        push_chunk(t0, self.stay_plan(a), first)
        yield from drain(self.end_ms)

    def _record(self, m: Message) -> None:
        if m.stream != "preauth.requested":
            return
        rid = m.value["request_id"]
        row = self.truth.requests.get(rid)
        if row is None:
            meta = m.meta or {}
            row = {
                "request_id": rid,
                "admission_id": m.value["admission_id"],
                "request_type": m.value["request_type"],
                "member_token": m.value["member_token"],
                "policy_id": m.value["policy_id"],
                "hospital_id": m.value["hospital_id"],
                "event_time": m.value["event_time"],
                "true_time": m.true_time,
                "first_deliver_at": m.deliver_at,
                "deliveries": 0,
                "is_fraud": meta.get("pattern") is not None,
                **meta,
            }
            self.truth.requests[rid] = row
        row["deliveries"] += 1
