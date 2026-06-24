"""
Notes:
@dataclass → “auto-generate class boilerplate”
frozen=True → “make it read-only after creation”
field() → “customize how a field is created (especially mutable defaults)”
"""
from dataclasses import dataclass, field
from typing import Literal

MachineStatus = Literal["RUNNING", "IDLE", "SETUP", "MAINTENANCE", "ALARM", "DOWN"]

@dataclass(frozen=True)
class MachineSpec:
    machine_id: str
    machine_type: str
    site: str
    line: str
    nominal_rpm: int
    max_temperature: float
    max_vibration: float
    rated_power_kw: float

@dataclass
class MachineState:
    status: MachineStatus = "RUNNING"
    production_count: int = 0
    tool_wear_percentage: float = 0.0
    last_temperature: float = 65.0
    last_vibration: float = 0.15
    cycle_counter: int = 0
    last_operator_id: str = "OP-100"
    maintenance_backlog_hours: float = 0.0
    active_order_id: str = "ORD-BOOTSTRAP"
    extra: dict[str, float] = field(default_factory=dict)
    