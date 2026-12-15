"""Sensor Connector: simulates the patients' sensors, filters faulty readings, publishes them over MQTT and serves the latest readings over REST."""

from __future__ import annotations

import json
import logging
import math
import os
import threading
import time
from datetime import datetime

import cherrypy
import requests

from Data_generator import SimulatedSensor, CONDITION_PROFILES, FaultScheduler, LOCAL_TZ
from MyMQTT import MyMQTT

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [SensorConnector] %(levelname)s: %(message)s",
)
log = logging.getLogger(__name__)

REST_PORT = 5003
SIMULATION_INTERVAL_SECONDS = 5
PATIENT_REFRESH_INTERVAL_SECONDS = 60  # also the heartbeat period towards the catalog

SERVICE_ID = os.getenv("SENSOR_CONNECTOR_ID", "sensor_connector")
# URL at which the other containers reach this REST API (registered in the catalog)
PUBLIC_URL = os.getenv("SENSOR_CONNECTOR_URL", f"http://sensor-connector:{REST_PORT}")
# A sensor is "online" if its last accepted reading is younger than this
DEVICE_ONLINE_SECONDS = 3 * SIMULATION_INTERVAL_SECONDS

# Empty if the catalog is unreachable at startup: the REST endpoints keep working
# and run_patient_refresh_loop() retries later.
mqtt_config: dict = {}
known_sensor_ids: list[str] = []

# None if the broker is unreachable: update_reading() skips publishing
# and run_patient_refresh_loop() retries the connection.
mqtt_client: MyMQTT | None = None

# _simulators[sensorID] = SimulatedSensor, always accessed under _simulators_lock.
# When both locks are needed, _simulators_lock is taken BEFORE _readings_lock (avoids deadlocks).
_simulators: dict[str, SimulatedSensor] = {}
_simulators_lock = threading.Lock()

_readings: dict[str, dict] = {}
_readings_lock = threading.Lock()

# Wide PHYSICAL limits (values a working sensor can never produce), not clinical
# thresholds. Diastolic up to 180: a renal_failure hypertensive crisis reaches ~155-160 mmHg.
PLAUSIBLE_LIMITS = {
    "heart_rate": (20, 250),
    "body_temperature": (30.0, 45.0),
    "blood_pressure_systolic": (50, 260),
    "blood_pressure_diastolic": (30, 180),
}
# Max change of each parameter vs the last accepted reading of the sensor
MAX_JUMP = {
    "heart_rate": 60,
    "body_temperature": 2.0,
    "blood_pressure_systolic": 60,
    "blood_pressure_diastolic": 40,
}
# After this many consecutive discards the jump check is skipped, so the
# sensor re-anchors on the new values
MAX_CONSECUTIVE_DISCARDS = 3

# Last accepted reading and consecutive discards per sensor, under _simulators_lock
_last_valid: dict[str, dict] = {}
_discard_count: dict[str, int] = {}
_device_stats: dict[str, dict] = {}

fault_scheduler = FaultScheduler()


def update_reading(sensor_id: str, payload: dict):
    """Store the latest reading of a sensor and publish it over MQTT if the publisher is connected."""
    with _readings_lock:
        _readings[sensor_id] = payload
    log.debug("Updated latest reading for sensor %s", sensor_id)

    if mqtt_client is not None:
        topic = mqtt_config.get("topics", {}).get("sensors", "iothealth/+/sensors").replace("+", sensor_id)
        try:
            mqtt_client.myPublish(topic, payload)
            log.debug("Published reading for sensor %s to topic %s", sensor_id, topic)
        except Exception as exc:
            log.warning("Failed to publish reading for sensor %s to MQTT: %s", sensor_id, exc)


def _stats(sensor_id: str) -> dict:
    return _device_stats.setdefault(
        sensor_id,
        {"accepted": 0, "discarded": 0, "last_discard_reason": None, "last_discard_at": None},
    )


def _discard(sensor_id: str, reason: str) -> bool:
    _discard_count[sensor_id] = _discard_count.get(sensor_id, 0) + 1
    stats = _stats(sensor_id)
    stats["discarded"] += 1
    stats["last_discard_reason"] = reason
    stats["last_discard_at"] = datetime.now(LOCAL_TZ).isoformat()
    log.warning("Reading discarded for %s: %s", sensor_id, reason)
    return False


def accept_reading(sensor_id: str, reading: dict) -> bool:
    """
    Checks completeness, physical plausibility and the jump from the last valid
    reading (skipped after MAX_CONSECUTIVE_DISCARDS discards). Call under _simulators_lock.
    """
    for param in PLAUSIBLE_LIMITS:
        value = reading.get(param)
        if not isinstance(value, (int, float)) or isinstance(value, bool) or math.isnan(value):
            return _discard(sensor_id, f"{param}={value} missing or not numeric")

    for param, (low, high) in PLAUSIBLE_LIMITS.items():
        if not low <= reading[param] <= high:
            return _discard(sensor_id, f"{param}={reading[param]} outside plausible range ({low}-{high})")
    if reading["blood_pressure_diastolic"] >= reading["blood_pressure_systolic"]:
        return _discard(
            sensor_id,
            f"blood_pressure_diastolic={reading['blood_pressure_diastolic']} not below "
            f"blood_pressure_systolic={reading['blood_pressure_systolic']}",
        )

    previous = _last_valid.get(sensor_id)
    if previous is not None and _discard_count.get(sensor_id, 0) < MAX_CONSECUTIVE_DISCARDS:
        for param, max_jump in MAX_JUMP.items():
            jump = abs(reading[param] - previous[param])
            if jump > max_jump:
                return _discard(
                    sensor_id,
                    f"{param}={reading[param]} jumped by {jump:g} from last valid "
                    f"{previous[param]} (max {max_jump})",
                )

    _last_valid[sensor_id] = reading
    _discard_count[sensor_id] = 0
    _stats(sensor_id)["accepted"] += 1
    return True


def run_simulation_loop():
    """Background loop: every SIMULATION_INTERVAL_SECONDS read all simulators, inject faults, preprocess and store the readings."""
    while True:
        time.sleep(SIMULATION_INTERVAL_SECONDS)

        with _simulators_lock:
            published = 0
            for sensor_id, sensor in _simulators.items():
                reading = sensor.read()
                reading = fault_scheduler.apply(sensor_id, reading, list(_simulators))
                if not accept_reading(sensor_id, reading):
                    continue
                update_reading(sensor_id, reading)
                published += 1
                log.debug("Simulated reading generated for sensor %s", sensor_id)

            if _simulators:
                log.info(
                    "Simulation cycle complete: %d of %d readings published",
                    published, len(_simulators),
                )


def apply_patient_list(patients: dict[str, str]) -> None:
    """Sync _simulators with the {sensorID: condition} dict from fetch_known_patients()."""
    global known_sensor_ids

    with _simulators_lock:
        if not patients and _simulators:
            log.warning(
                "Catalog returned no patients — removing all %d simulator(s)",
                len(_simulators),
            )

        for sensor_id in list(_simulators):
            if sensor_id not in patients:
                del _simulators[sensor_id]
                _last_valid.pop(sensor_id, None)
                _discard_count.pop(sensor_id, None)
                _device_stats.pop(sensor_id, None)
                with _readings_lock:
                    _readings.pop(sensor_id, None)
                log.info("Sensor %s removed (no longer in the catalog)", sensor_id)

        for sensor_id, condition in patients.items():
            current = _simulators.get(sensor_id)
            if current is None:
                _simulators[sensor_id] = SimulatedSensor(sensor_id, condition=condition)
                log.info("Sensor %s added with condition '%s'", sensor_id, condition)
            elif current.condition != condition:
                _simulators[sensor_id] = SimulatedSensor(sensor_id, condition=condition)
                log.info(
                    "Sensor %s condition changed from '%s' to '%s'",
                    sensor_id, current.condition, condition,
                )

        known_sensor_ids = sorted(_simulators)


def run_patient_refresh_loop(catalog_url: str) -> None:
    """Background loop: retry missing catalog config / MQTT connection, then refresh the patient list and the catalog registration."""
    global mqtt_config, mqtt_client

    while True:
        time.sleep(PATIENT_REFRESH_INTERVAL_SECONDS)

        try:
            if mqtt_client is None:
                if not mqtt_config:
                    cfg = fetch_catalog_config(catalog_url, attempts=1)
                    if cfg is not None:
                        mqtt_config = cfg.get("mqtt", {})
                        log.info(
                            "Catalog config retrieved: broker=%s:%s, topics=%s",
                            mqtt_config.get("broker_host"),
                            mqtt_config.get("broker_port"),
                            mqtt_config.get("topics"),
                        )
                if mqtt_config:
                    client = connect_mqtt_publisher(mqtt_config, attempts=1)
                    if client is not None:
                        mqtt_client = client
                        log.info(
                            "MQTT publisher connected to broker %s:%s",
                            mqtt_config.get("broker_host"), mqtt_config.get("broker_port"),
                        )

            patients = fetch_known_patients(catalog_url, attempts=1)
            if patients is None:
                log.warning("Health Catalog unreachable — keeping the current sensor list")
            else:
                apply_patient_list(patients)

            register_with_catalog(catalog_url)
        except Exception:
            log.exception("Patient refresh failed")


def sensor_status(sensor_id: str) -> dict | None:
    """Device status of one sensor (online/offline, reading age, condition, counters), or None if not handled here."""
    with _simulators_lock:
        simulator = _simulators.get(sensor_id)
        if simulator is None:
            return None
        stats = dict(_stats(sensor_id))
        consecutive_discards = _discard_count.get(sensor_id, 0)
        with _readings_lock:
            reading = _readings.get(sensor_id)

    age = None
    if reading is not None:
        age = (datetime.now(LOCAL_TZ) - datetime.fromisoformat(reading["timestamp"])).total_seconds()

    return {
        "sensorID": sensor_id,
        "condition": simulator.condition,
        "online": age is not None and age <= DEVICE_ONLINE_SECONDS,
        "last_reading_at": reading["timestamp"] if reading else None,
        "seconds_since_last_reading": round(age, 1) if age is not None else None,
        "consecutive_discards": consecutive_discards,
        "accepted_readings": stats["accepted"],
        "discarded_readings": stats["discarded"],
        "last_discard_reason": stats["last_discard_reason"],
        "last_discard_at": stats["last_discard_at"],
    }


class SensorConnectorService:
    exposed = True

    @staticmethod
    def _json(obj) -> bytes:
        # With a non-text Content-Type CherryPy does not encode str: return bytes
        cherrypy.response.headers["Content-Type"] = "application/json"
        return json.dumps(obj).encode("utf-8")

    def GET(self, *path, **params):
        if len(path) == 0:
            raise cherrypy.HTTPError(400, "Bad request")

        elif path[0] == "health":
            return self._json({"status": "ok", "service": "sensor_connector"})

        elif path[0] == "sensors":
            # GET /sensors
            if len(path) == 1:
                with _readings_lock:
                    sensor_ids = list(_readings.keys())
                return self._json({"sensors": sensor_ids})

            # GET /sensors/latest
            elif len(path) == 2 and path[1] == "latest":
                with _readings_lock:
                    readings = list(_readings.values())
                return self._json({"readings": readings})

            # GET /sensors/<sensorID>/latest
            elif len(path) == 3 and path[2] == "latest":
                sensor_id = path[1]
                with _readings_lock:
                    reading = _readings.get(sensor_id)
                if reading is None:
                    raise cherrypy.HTTPError(404, f"No reading available for sensor {sensor_id}")
                return self._json(reading)

            # GET /sensors/<sensorID>/status
            elif len(path) == 3 and path[2] == "status":
                status = sensor_status(path[1])
                if status is None:
                    raise cherrypy.HTTPError(404, f"Sensor {path[1]} is not handled by this connector")
                return self._json(status)

            else:
                raise cherrypy.HTTPError(400, "Bad request")

        else:
            raise cherrypy.HTTPError(400, "Bad request")


def fetch_catalog_config(catalog_url: str, attempts: int = 10) -> dict | None:
    """Retrieve the MQTT config from the catalog, or None if it is unreachable after all retries."""
    for attempt in range(attempts):
        try:
            resp = requests.get(
                f"{catalog_url}/config", params={"service": "sensor_connector"}, timeout=5
            )
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:
            log.warning("Catalog not ready (attempt %d/%d): %s", attempt + 1, attempts, exc)
            if attempt < attempts - 1:
                time.sleep(3)
    return None


def fetch_known_patients(catalog_url: str, attempts: int = 10) -> dict[str, str] | None:
    """Return {sensorID: condition} for all catalog patients, or None if the catalog is unreachable."""
    for attempt in range(attempts):
        try:
            resp = requests.get(f"{catalog_url}/get_all_patients", timeout=5)
            resp.raise_for_status()
            patients = resp.json()
            conditions = {}
            for p in patients:
                if not p.get("sensorID") or p["sensorID"].strip().upper() == "N/A":
                    continue
                condition = p.get("condition", "healthy")
                if condition not in CONDITION_PROFILES:
                    log.warning(
                        "Unknown condition '%s' for sensor %s — using 'healthy' instead",
                        condition, p["sensorID"],
                    )
                    condition = "healthy"
                conditions[p["sensorID"]] = condition
            return conditions
        except Exception as exc:
            log.warning("Catalog not ready (attempt %d/%d): %s", attempt + 1, attempts, exc)
            if attempt < attempts - 1:
                time.sleep(3)
    return None


def register_with_catalog(catalog_url: str) -> bool:
    """Register (or refresh) this connector in the catalog device registry; also used as a heartbeat."""
    sensor_topic = mqtt_config.get("topics", {}).get("sensors", "iothealth/+/sensors")
    with _simulators_lock:
        sensor_ids = sorted(_simulators)
    body = {
        "deviceID": SERVICE_ID,
        "type": "sensor_connector",
        "rest_endpoint": PUBLIC_URL,
        "rest_paths": ["/health", "/sensors", "/sensors/latest",
                       "/sensors/<sensorID>/latest", "/sensors/<sensorID>/status"],
        "mqtt": {"publish": [sensor_topic.replace("+", s) for s in sensor_ids]},
        "sensors": sensor_ids,
        "measures": ["heart_rate", "body_temperature",
                     "blood_pressure_systolic", "blood_pressure_diastolic"],
    }
    try:
        resp = requests.post(f"{catalog_url}/register_device", json=body, timeout=5)
        resp.raise_for_status()
        # a catalog without /register_device answers 200 with an empty body
        if resp.json().get("status") != "registered":
            raise ValueError(f"unexpected answer from the catalog: {resp.text[:100]!r}")
        log.info("Registered in the catalog as '%s' (%d sensors)", SERVICE_ID, len(sensor_ids))
        return True
    except Exception as exc:
        log.warning("Device registration in the catalog failed: %s", exc)
        return False


def connect_mqtt_publisher(mqtt_config: dict, attempts: int = 10) -> MyMQTT | None:
    """Connect a publisher-only MyMQTT client, or return None if the broker is unreachable."""
    if not mqtt_config:
        log.warning(
            "No mqtt_config available (Health Catalog was unreachable at "
            "startup) — MQTT publishing will be disabled."
        )
        return None

    broker_host = mqtt_config.get("broker_host", "message_broker")
    broker_port = int(mqtt_config.get("broker_port", 1883))

    for attempt in range(attempts):
        try:
            client = MyMQTT("SensorConnector_Publisher", broker_host, broker_port, None)
            client.start()
            return client
        except Exception as exc:
            log.warning("Broker not ready (attempt %d/%d): %s", attempt + 1, attempts, exc)
            if attempt < attempts - 1:
                time.sleep(3)

    log.warning(
        "Could not connect to the MQTT broker after %d attempt(s). Continuing "
        "without MQTT publishing — readings will still be stored via REST.",
        attempts,
    )
    return None


def main():
    global mqtt_config, known_sensor_ids, mqtt_client

    # Docker: conf.json (http://catalog:8080). Outside Docker: CATALOG_URL=http://127.0.0.1:8080
    catalog_url = os.getenv("CATALOG_URL", json.load(open("conf.json"))["catalog_url"])

    cfg = fetch_catalog_config(catalog_url)
    if cfg is None:
        log.warning(
            "Health Catalog unreachable after 10 attempts. Starting Sensor "
            "Connector with an EMPTY mqtt_config — catalog-dependent features "
            "will be unavailable until the catalog becomes reachable."
        )
        mqtt_config = {}
    else:
        mqtt_config = cfg.get("mqtt", {})
        log.info(
            "Catalog config retrieved: broker=%s:%s, topics=%s",
            mqtt_config.get("broker_host"),
            mqtt_config.get("broker_port"),
            mqtt_config.get("topics"),
        )

    mqtt_client = connect_mqtt_publisher(mqtt_config)
    if mqtt_client is not None:
        log.info("MQTT publisher connected to broker %s:%s", mqtt_config.get("broker_host"), mqtt_config.get("broker_port"))

    patients = fetch_known_patients(catalog_url)
    if patients is None:
        log.warning(
            "Health Catalog unreachable after 10 attempts. Starting Sensor "
            "Connector with an EMPTY known_sensor_ids list — catalog-dependent "
            "features will be unavailable until the catalog becomes reachable."
        )
        known_sensor_ids = []
    else:
        known_sensor_ids = list(patients.keys())
        log.info("Known sensor IDs retrieved from catalog: %d found", len(known_sensor_ids))

    apply_patient_list(patients if patients is not None else {})
    with _simulators_lock:
        n_simulators = len(_simulators)
    log.info("%d simulator(s) created", n_simulators)
    if n_simulators == 0:
        log.warning(
            "No known sensorIDs available — the simulation loop will stay idle "
            "until the next successful refresh from the catalog."
        )

    register_with_catalog(catalog_url)

    threading.Thread(target=run_simulation_loop, daemon=True).start()
    threading.Thread(target=run_patient_refresh_loop, args=(catalog_url,), daemon=True).start()
    log.info("Patient list will be refreshed every %d seconds", PATIENT_REFRESH_INTERVAL_SECONDS)

    conf = {
        '/': {
            'request.dispatch': cherrypy.dispatch.MethodDispatcher(),
            # stateless REST API: no session cookie needed
        }
    }

    cherrypy.config.update({
        'server.socket_host': '0.0.0.0',
        'server.socket_port': REST_PORT,
        'engine.autoreload.on': False,  # no restart when a source file changes
        'log.screen': False,  # CherryPy logs go through `logging` only (no duplicates)
    })

    log.info("Sensor Connector starting up, REST API listening on port %d", REST_PORT)
    cherrypy.tree.mount(SensorConnectorService(), '/', conf)
    cherrypy.engine.start()
    cherrypy.engine.block()


if __name__ == "__main__":
    main()
