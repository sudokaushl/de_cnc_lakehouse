from models import MachineSpec
from typing import List, Tuple

MACHINE_SPECS: List[MachineSpec] = [
    MachineSpec("CNC_LATHE_001", "LATHE", "FROSTLAKE_PLANT_01", "LINE_A", 3200, 96.0, 0.45, 18.5),
    MachineSpec("CNC_LATHE_002", "LATHE", "FROSTLAKE_PLANT_01", "LINE_A", 3150, 96.0, 0.45, 18.0),
    MachineSpec("CNC_MILL_001", "MILL", "FROSTLAKE_PLANT_01", "LINE_B", 3400, 98.0, 0.42, 22.0),
    MachineSpec("CNC_MILL_002", "MILL", "FROSTLAKE_PLANT_01", "LINE_B", 3450, 98.0, 0.42, 22.5),
    MachineSpec("CNC_MILL_003", "MILL", "FROSTLAKE_PLANT_01", "LINE_B", 3550, 100.0, 0.44, 24.0),
    MachineSpec("CNC_ROUTER_001", "ROUTER", "FROSTLAKE_PLANT_01", "LINE_C", 2800, 90.0, 0.38, 16.5),
    MachineSpec("CNC_GRINDER_001", "GRINDER", "FROSTLAKE_PLANT_01", "LINE_C", 2900, 92.0, 0.40, 17.0),
    MachineSpec("CNC_DRILL_001", "DRILL", "FROSTLAKE_PLANT_01", "LINE_D", 2600, 88.0, 0.35, 12.5),
    MachineSpec("CNC_PRESS_001", "PRESS", "FROSTLAKE_PLANT_01", "LINE_D", 1800, 82.0, 0.28, 14.0),
    MachineSpec("CNC_ROBOT_001", "ROBOT", "FROSTLAKE_PLANT_01", "LINE_E", 1500, 78.0, 0.22, 10.0),
]

FAILURES_EVENTS: List[Tuple[str, str]] = [
    ("SPINDLE_OVERHEAT", "Spindle temperature exceeded threshold"),
    ("VIBRATION_ANOMALY", "Vibration signature exceeded baseline envelope"),
    ("COOLANT_LEAK", "Coolant flow dropped below expected operating window"),
    ("HYDRAULIC_PRESSURE_DROP", "Hydraulic pressure dropped during active cycle"),
    ("MOTOR_OVERLOAD", "Main drive current exceeded safe operating threshold"),
    ("EMERGENCY_STOP", "Emergency stop triggered from operator station"),
    ("TOOL_BREAKAGE", "Tool breakage detected by load and vibration pattern"),
    ("NETWORK_COMMUNICATION_LOSS", "Controller heartbeat missed telemetry reporting window"),
]

MATERIAL_TYPES: List[str] = ["ALUMINUM_6061", "STEEL_4140", "TITANIUM_GRADE5", "ABS", "COPPER_C110"]
CAMERA_STATIONS: List[str] = ["VISION_A", "VISION_B", "VISION_C"]
SHIFTS: List[str] = ["DAY", "SWING", "NIGHT"]
OPERATORS: List[str] = ["OP-101", "OP-102", "OP-103", "OP-104", "OP-105", "OP-106"]
INSPECTORS: List[str] = ["QA-201", "QA-202", "QA-203"]
MAINTENANCE_CREWS: List[str] = ["MT-301", "MT-302", "MT-303"]
ALERTS: List[str] = ["THRESHOLD_WARNING", "ANOMALY_WARNING", "QUALITY_WARNING"]