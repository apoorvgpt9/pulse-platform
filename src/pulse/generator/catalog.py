"""Static, synthetic reference data: cities, diagnoses, procedures and room categories.

Everything here is invented for the fictional insurer Kestrel. Diagnosis codes look like ICD-10 (a chapter
letter, two digits, a suffix) but carry an ``S`` marker and are not real classifications. Costs are in
paise (1 INR = 100 paise) so that sums stay exact integers.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum


@dataclass(frozen=True)
class City:
    name: str
    cost_multiplier: float  # relative to the national median cost
    weight: float  # share of hospitals and members


CITIES: tuple[City, ...] = (
    City("Bangalore", 1.15, 0.20),
    City("Pune", 1.00, 0.15),
    City("Ghaziabad", 0.90, 0.12),
    City("Mumbai", 1.25, 0.22),
    City("Chennai", 1.05, 0.16),
    City("Hyderabad", 1.05, 0.15),
)


class Room(IntEnum):
    """Room categories, ordered by cost. The order matters: a policy cap allows a room <= the cap."""

    GENERAL = 0
    SEMI_PRIVATE = 1
    PRIVATE = 2
    SUITE = 3
    ICU = 4


ROOM_DAILY_RENT_INR: dict[Room, int] = {
    Room.GENERAL: 2_000,
    Room.SEMI_PRIVATE: 4_000,
    Room.PRIVATE: 7_000,
    Room.SUITE: 15_000,
    Room.ICU: 12_000,
}


@dataclass(frozen=True)
class Diagnosis:
    code: str
    name: str
    chronic: bool = False  # a pre-existing disease (PED) when the member had it at enrolment
    accident: bool = False  # accidents skip the initial 30-day waiting period


DIAGNOSES: tuple[Diagnosis, ...] = (
    Diagnosis("K35.S1", "(synthetic) acute appendicitis-like"),
    Diagnosis("K40.S1", "(synthetic) inguinal hernia-like"),
    Diagnosis("K80.S1", "(synthetic) gallstone disease-like"),
    Diagnosis("H25.S1", "(synthetic) age-related cataract-like"),
    Diagnosis("M17.S1", "(synthetic) knee osteoarthritis-like", chronic=True),
    Diagnosis("I21.S1", "(synthetic) acute myocardial infarction-like"),
    Diagnosis("I10.S1", "(synthetic) essential hypertension-like", chronic=True),
    Diagnosis("E11.S1", "(synthetic) type 2 diabetes-like", chronic=True),
    Diagnosis("N18.S1", "(synthetic) chronic kidney disease-like", chronic=True),
    Diagnosis("N20.S1", "(synthetic) kidney stone-like"),
    Diagnosis("J18.S1", "(synthetic) pneumonia-like"),
    Diagnosis("A90.S1", "(synthetic) dengue-like fever"),
    Diagnosis("A09.S1", "(synthetic) gastroenteritis-like"),
    Diagnosis("O80.S1", "(synthetic) normal delivery-like"),
    Diagnosis("O82.S1", "(synthetic) caesarean delivery-like"),
    Diagnosis("S72.S1", "(synthetic) femur fracture-like", accident=True),
    Diagnosis("S06.S1", "(synthetic) head injury-like", accident=True),
    Diagnosis("C50.S1", "(synthetic) breast neoplasm-like", chronic=True),
    Diagnosis("K29.S1", "(synthetic) gastritis-like"),
    Diagnosis("J45.S1", "(synthetic) asthma exacerbation-like", chronic=True),
)


class Kind(IntEnum):
    DAYCARE = 0
    MEDICAL = 1
    SURGICAL = 2


@dataclass(frozen=True)
class Procedure:
    code: str
    name: str
    kind: Kind
    median_cost_inr: int  # national median estimate; city multiplier applies
    los_hours_median: float  # median length of stay (lognormal)
    typical_room: Room
    diagnoses: tuple[str, ...]  # diagnoses this procedure is normally used for
    specific_waiting_months: int = 0  # disease-specific waiting period (synthetic parameter)
    sublimit_inr: int | None = None  # per-claim sub-limit (synthetic parameter)
    cost_class: int = 1  # 1 = low ... 5 = very high; upcoding moves a case up classes


PROCEDURES: tuple[Procedure, ...] = (
    Procedure("PR-APPX", "(synthetic) laparoscopic appendectomy", Kind.SURGICAL, 85_000, 60, Room.SEMI_PRIVATE,
              ("K35.S1",), cost_class=2),
    Procedure("PR-HERN", "(synthetic) hernia repair", Kind.SURGICAL, 70_000, 48, Room.SEMI_PRIVATE,
              ("K40.S1",), specific_waiting_months=24, cost_class=2),
    Procedure("PR-CHOL", "(synthetic) laparoscopic cholecystectomy", Kind.SURGICAL, 95_000, 60, Room.SEMI_PRIVATE,
              ("K80.S1",), specific_waiting_months=24, cost_class=2),
    Procedure("PR-CATR", "(synthetic) cataract surgery", Kind.DAYCARE, 45_000, 8, Room.GENERAL,
              ("H25.S1",), specific_waiting_months=24, sublimit_inr=40_000, cost_class=1),
    Procedure("PR-TKR", "(synthetic) total knee replacement", Kind.SURGICAL, 320_000, 120, Room.PRIVATE,
              ("M17.S1",), specific_waiting_months=24, cost_class=5),
    Procedure("PR-PTCA", "(synthetic) coronary angioplasty", Kind.SURGICAL, 280_000, 72, Room.ICU,
              ("I21.S1",), cost_class=5),
    Procedure("PR-CABG", "(synthetic) coronary bypass graft", Kind.SURGICAL, 450_000, 168, Room.ICU,
              ("I21.S1",), cost_class=5),
    Procedure("PR-MEDHT", "(synthetic) hypertensive crisis management", Kind.MEDICAL, 40_000, 72, Room.GENERAL,
              ("I10.S1",), cost_class=1),
    Procedure("PR-MEDDM", "(synthetic) diabetic complication management", Kind.MEDICAL, 55_000, 96, Room.GENERAL,
              ("E11.S1",), cost_class=2),
    Procedure("PR-DIAL", "(synthetic) haemodialysis session", Kind.DAYCARE, 6_000, 6, Room.GENERAL,
              ("N18.S1",), cost_class=1),
    Procedure("PR-URS", "(synthetic) ureteroscopic stone removal", Kind.SURGICAL, 75_000, 36, Room.SEMI_PRIVATE,
              ("N20.S1",), specific_waiting_months=24, cost_class=2),
    Procedure("PR-MEDPN", "(synthetic) pneumonia management", Kind.MEDICAL, 60_000, 120, Room.GENERAL,
              ("J18.S1",), cost_class=2),
    Procedure("PR-MEDDG", "(synthetic) dengue management", Kind.MEDICAL, 45_000, 96, Room.GENERAL,
              ("A90.S1",), cost_class=1),
    Procedure("PR-MEDGE", "(synthetic) gastroenteritis management", Kind.MEDICAL, 25_000, 48, Room.GENERAL,
              ("A09.S1", "K29.S1"), cost_class=1),
    Procedure("PR-NDEL", "(synthetic) normal delivery", Kind.MEDICAL, 50_000, 48, Room.SEMI_PRIVATE,
              ("O80.S1",), specific_waiting_months=9, cost_class=1),
    Procedure("PR-CSEC", "(synthetic) caesarean section", Kind.SURGICAL, 90_000, 96, Room.SEMI_PRIVATE,
              ("O82.S1",), specific_waiting_months=9, cost_class=2),
    Procedure("PR-ORIF", "(synthetic) fracture fixation", Kind.SURGICAL, 150_000, 96, Room.SEMI_PRIVATE,
              ("S72.S1",), cost_class=3),
    Procedure("PR-NEURO", "(synthetic) head injury observation", Kind.MEDICAL, 80_000, 72, Room.ICU,
              ("S06.S1",), cost_class=3),
    Procedure("PR-CHEMO", "(synthetic) chemotherapy cycle", Kind.DAYCARE, 60_000, 8, Room.GENERAL,
              ("C50.S1",), cost_class=2),
    Procedure("PR-MEDAS", "(synthetic) asthma exacerbation management", Kind.MEDICAL, 30_000, 48, Room.GENERAL,
              ("J45.S1",), cost_class=1),
)  # fmt: skip

DIAGNOSIS_BY_CODE = {d.code: d for d in DIAGNOSES}
PROCEDURE_BY_CODE = {p.code: p for p in PROCEDURES}
PROCEDURES_FOR_DIAGNOSIS: dict[str, tuple[Procedure, ...]] = {
    d.code: tuple(p for p in PROCEDURES if d.code in p.diagnoses) for d in DIAGNOSES
}
# How often each diagnosis is the reason for an admission (synthetic case mix).
DIAGNOSIS_WEIGHTS: dict[str, float] = {
    "K35.S1": 4, "K40.S1": 3, "K80.S1": 3, "H25.S1": 6, "M17.S1": 2, "I21.S1": 2, "I10.S1": 4, "E11.S1": 4,
    "N18.S1": 5, "N20.S1": 3, "J18.S1": 6, "A90.S1": 6, "A09.S1": 7, "O80.S1": 4, "O82.S1": 3, "S72.S1": 2,
    "S06.S1": 1, "C50.S1": 2, "K29.S1": 4, "J45.S1": 3,
}  # fmt: skip

PLANS_SUM_INSURED_INR: tuple[int, ...] = (300_000, 500_000, 1_000_000, 2_500_000)
PLAN_WEIGHTS: tuple[float, ...] = (0.30, 0.40, 0.22, 0.08)
ROOM_CAPS: tuple[Room, ...] = (Room.GENERAL, Room.SEMI_PRIVATE, Room.PRIVATE, Room.SUITE)
ROOM_CAP_WEIGHTS: tuple[float, ...] = (0.25, 0.40, 0.25, 0.10)

INITIAL_WAITING_DAYS = 30  # synthetic parameter (config/rules/eligibility.yaml mirrors it)
PED_WAITING_MONTHS = 36  # synthetic parameter


def upcode(proc: Procedure) -> Procedure:
    """The most expensive procedure *not* normally used for this procedure's diagnoses (upcoding)."""
    candidates = [
        p for p in PROCEDURES if p.cost_class > proc.cost_class and not set(p.diagnoses) & set(proc.diagnoses)
    ]
    if not candidates:
        return proc
    return min(candidates, key=lambda p: (p.cost_class, p.code))
