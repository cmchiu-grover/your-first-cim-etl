"""Static dimension data, mirroring the Your First CIM master tables.

eqp_info / station_info / prod_info / standard_times / status_types from the
original app, reduced to the rows the demo needs.
"""

# status_id -> status_name (status_types); 1 = run, as in the original queries
STATUS_TYPES = {1: "run", 2: "down", 3: "idle"}

# eqp_info joined with station_info
EQUIPMENT = [
    {"eqp_id": 1, "eqp_code": "EQP-01", "eqp_type_id": 1, "eqp_type": "ETCH",
     "station_id": 1, "station_name": "ETCH-01", "module_name": "ETCH"},
    {"eqp_id": 2, "eqp_code": "EQP-02", "eqp_type_id": 1, "eqp_type": "ETCH",
     "station_id": 1, "station_name": "ETCH-01", "module_name": "ETCH"},
    {"eqp_id": 3, "eqp_code": "EQP-03", "eqp_type_id": 2, "eqp_type": "CVD",
     "station_id": 2, "station_name": "CVD-01", "module_name": "CVD"},
    {"eqp_id": 4, "eqp_code": "EQP-04", "eqp_type_id": 2, "eqp_type": "CVD",
     "station_id": 2, "station_name": "CVD-01", "module_name": "CVD"},
    {"eqp_id": 5, "eqp_code": "EQP-05", "eqp_type_id": 3, "eqp_type": "CMP",
     "station_id": 3, "station_name": "CMP-01", "module_name": "CMP"},
    {"eqp_id": 6, "eqp_code": "EQP-06", "eqp_type_id": 3, "eqp_type": "CMP",
     "station_id": 3, "station_name": "CMP-01", "module_name": "CMP"},
]

PRODUCTS = [
    {"prod_id": 1, "prod_code": "P-100", "prod_name": "Logic Wafer"},
    {"prod_id": 2, "prod_code": "P-200", "prod_name": "Memory Wafer"},
    {"prod_id": 3, "prod_code": "P-300", "prod_name": "Sensor Wafer"},
]

# standard_times: standard minutes per unit, keyed by (prod_id, eqp_type_id)
STANDARD_TIMES = {
    (1, 1): 12.0, (2, 1): 15.0, (3, 1): 10.0,
    (1, 2): 20.0, (2, 2): 18.0, (3, 2): 14.0,
    (1, 3): 9.0, (2, 3): 11.0, (3, 3): 8.0,
}

EQUIPMENT_BY_ID = {e["eqp_id"]: e for e in EQUIPMENT}
PRODUCTS_BY_ID = {p["prod_id"]: p for p in PRODUCTS}
