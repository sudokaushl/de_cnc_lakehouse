"""
Notes:
    - telemetry = sensor stream
    - failures = incident stream
    - maintenance = CMMS stream
    - orders = MES/ERP stream
    - quality = QA stream
    - alerts = anomaly detection stream
"""


from collections.abc import Iterable
from datetime import datetime, timezone
from typing import Dict
import random
import uuid

from config import DataSimulatorSetting
from machines import (
    ALERTS,
    CAMERA_STATIONS,
    FAILURES_EVENTS,
    INSPECTORS,
    MACHINE_SPECS,
    MAINTENANCE_CREWS,
    MATERIAL_TYPES,
    OPERATORS,
    SHIFTS,
)
from models import MachineSpec, MachineState

def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


class FactoryEventGenerator:
    def __init__(self, settings: DataSimulatorSetting) -> None:
        self.settings = settings
        self.random = random.Random(42)
        self.state = {
            spec.machine_id: MachineState(last_operator_id=self.random.choice(OPERATORS))
            for spec in MACHINE_SPECS
        }

    def iter_events(self) -> Iterable[tuple[str, dict]]:
        for spec in MACHINE_SPECS:
            yield self.settings.telemetry_topic, self.generate_telemetry(spec)

            if self.random.random() < self.settings.failure_probability:
                yield self.settings.failures_topic, self.generate_failure(spec)

            if self.random.random() < self.settings.maintenance_probability:
                yield self.settings.maintenance_topic, self.generate_maintenance_alert(spec)

            if self.random.random() < self.settings.quality_probability:
                yield self.settings.quality_topic, self.generate_quality_inspection(spec)

            if self.random.random() < self.settings.order_probability:
                yield self.settings.orders_topic, self.generate_production_order(spec)

            if self.random.random() < self.settings.failure_probability / 2:
                yield self.settings.alerts_topic, self.generate_alert(spec)


    def generate_telemetry(self, spec: MachineSpec) -> dict:
        state = self.state[spec.machine_id]
        state.cycle_counter += 1
        base_temp = max(45.0, min(spec.max_temperature - 2.0, state.last_temperature + self.random.uniform(-2.0, 2.5)))
        base_vibration = max(0.05, min(spec.max_vibration, state.last_vibration + self.random.uniform(-0.03, 0.05)))
        rpm = max(0, int(self.random.gauss(spec.nominal_rpm, spec.nominal_rpm * 0.08)))
        power = max(0.5, round(spec.rated_power_kw * self.random.uniform(0.45, 1.15), 2))
        hydraulic = round(self.random.uniform(68.0, 92.0), 2)
        coolant = round(self.random.uniform(12.0, 18.0), 2)
        spindle_load = round(min(100.0, max(12.0, self.random.gauss(72.0, 12.0))), 2)
        state.tool_wear_percentage = min(100.0, max(0.0, state.tool_wear_percentage + self.random.uniform(0.05, 0.7)))

        if state.status == "RUNNING":
            state.production_count += self.random.randint(1, 4)
        if base_temp > spec.max_temperature * 0.96 or base_vibration > spec.max_vibration * 0.95:
            state.status = "ALARM"
        elif state.cycle_counter % 45 == 0:
            state.status = self.random.choice(["IDLE", "SETUP", "RUNNING"])
        elif state.status != "DOWN":
            state.status = "RUNNING"

        state.last_temperature = round(base_temp, 2)
        state.last_vibration = round(base_vibration, 3)
        state.maintenance_backlog_hours = max(0.0, state.maintenance_backlog_hours + self.random.uniform(-0.2, 0.8))
        state.last_operator_id = self.random.choice(OPERATORS)

        return {
            "machine_id": spec.machine_id,
            "machine_type": spec.machine_type,
            "site": spec.site,
            "line": spec.line,
            "timestamp": utc_now(),
            "temperature": state.last_temperature,
            "vibration": state.last_vibration,
            "rpm": rpm,
            "power_consumption_kw": power,
            "hydraulic_pressure_bar": hydraulic,
            "coolant_flow_rate": coolant,
            "tool_wear_percentage": round(state.tool_wear_percentage, 2),
            "spindle_load_percentage": spindle_load,
            "production_count": state.production_count,
            "maintenance_backlog_hours": round(state.maintenance_backlog_hours, 2),
            "operator_id": state.last_operator_id,
            "status": state.status,
        }

    def generate_failure(self, spec: MachineSpec) -> dict:
        state = self.state[spec.machine_id]
        event_type, message = self.random.choice(FAILURES_EVENTS)
        severity = self.random.choices(["MEDIUM", "HIGH", "CRITICAL"], weights=[0.55, 0.35, 0.10], k=1)[0]
        state.status = "DOWN" if severity == "CRITICAL" else "ALARM"
        return {
            "event_id": f"EVT-{uuid.uuid4().hex[:10].upper()}",
            "machine_id": spec.machine_id,
            "machine_type": spec.machine_type,
            "severity": severity,
            "event_type": event_type,
            "message": message,
            "timestamp": utc_now(),
            "recommended_action": self.random.choice(
                [
                    "Inspect spindle assembly",
                    "Dispatch maintenance crew",
                    "Pause order and isolate machine",
                    "Inspect coolant line and seals",
                ]
            ),
        }

    def generate_maintenance_alert(self, spec: MachineSpec) -> dict:
        state = self.state[spec.machine_id]
        state.status = self.random.choice(["MAINTENANCE", "RUNNING", "IDLE"])
        return {
            "maintenance_id": f"MAINT-{uuid.uuid4().hex[:10].upper()}",
            "machine_id": spec.machine_id,
            "timestamp": utc_now(),
            "maintenance_type": self.random.choice(["PREVENTIVE", "INSPECTION", "CORRECTIVE"]),
            "priority": self.random.choice(["LOW", "MEDIUM", "HIGH"]),
            "crew_id": self.random.choice(MAINTENANCE_CREWS),
            "estimated_duration_minutes": self.random.choice([30, 45, 60, 90, 120]),
            "backlog_hours": round(state.maintenance_backlog_hours, 2),
            "status": self.random.choice(["OPEN", "PLANNED", "IN_PROGRESS"]),
        }

    def generate_production_order(self, spec: MachineSpec) -> dict:
        state = self.state[spec.machine_id]
        state.active_order_id = f"ORD-{uuid.uuid4().hex[:8].upper()}"
        quantity = self.random.choice([40, 60, 80, 120, 200])
        completed = min(quantity, max(0, quantity - self.random.randint(0, 12)))
        return {
            "order_id": state.active_order_id,
            "machine_id": spec.machine_id,
            "product_id": f"PRD-{self.random.randint(1000, 9999)}",
            "shift": self.random.choice(SHIFTS),
            "operator_id": state.last_operator_id,
            "material_type": self.random.choice(MATERIAL_TYPES),
            "quantity": quantity,
            "cycle_time_seconds": round(self.random.uniform(28.0, 135.0), 2),
            "scrap_rate": round(self.random.uniform(0.0, 0.09), 4),
            "completed_units": completed,
            "timestamp": utc_now(),
        }

    def generate_quality_inspection(self, spec: MachineSpec) -> dict:
        passed = self.random.random() > 0.08
        return {
            "inspection_id": f"QAI-{uuid.uuid4().hex[:10].upper()}",
            "machine_id": spec.machine_id,
            "timestamp": utc_now(),
            "defect_rate": round(self.random.uniform(0.0, 0.08), 4),
            "dimensional_accuracy_mm": round(self.random.uniform(0.002, 0.095), 4),
            "passed": passed,
            "camera_station": self.random.choice(CAMERA_STATIONS),
            "inspector_id": self.random.choice(INSPECTORS),
        }

    def generate_alert(self, spec: MachineSpec) -> Dict:
        state = self.state[spec.machine_id]
        return {
            "alert_id": f"ALT-{uuid.uuid4().hex[:10].upper()}",
            "machine_id": spec.machine_id,
            "timestamp": utc_now(),
            "alert_type": self.random.choice(ALERTS),
            "status": state.status,
            "temprature": state.last_temperature,
            "vibration": state.last_vibration,
            "message": self.random.choice(
                [
                    "Trend drift detected in spindle load",
                    "Energy draw exceeded rolling baseline",
                    "Repeated minor anomalies observed across recent cycles",
                ]
            ),
        }