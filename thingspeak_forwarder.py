"""ThingSpeak Forwarder: forwards sensor readings and Data Processor stats to ThingSpeak, respecting the 15 s write interval."""

from __future__ import annotations  # needed for "dict | None" type hints on Python 3.9 (Docker image)

import json
import logging
import os
import threading
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
import requests
from flask import Flask, jsonify

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [ThingSpeakFwd] %(levelname)s: %(message)s",
)
log = logging.getLogger(__name__)

HEALTH_CATALOG_URL  = os.getenv("HEALTH_CATALOG_URL", "http://Catalog:8080")  # set in docker-compose.yml
THINGSPEAK_API_URL  = "https://api.thingspeak.com/update.json"
REST_PORT           = 5004
WRITE_INTERVAL_SEC  = 15  # ThingSpeak free-tier minimum interval
QUEUE_POLL_INTERVAL = 1  # How often the sender thread checks the queue (s)

# Metric name -> ThingSpeak field number
FIELD_MAP = {
    "heart_rate":                "field1",
    "body_temperature":          "field2",
    "blood_pressure_systolic":   "field3",
    "blood_pressure_diastolic":  "field4",
    "rolling_mean_hr":           "field5",
    "z_score_hr":                "field6",
}

NODERED_URL = "http://clinician-portal:1880/thingspeak/update"

# The patient bot exposes a REST endpoint, so Telegram credentials stay in one service.
PATIENT_BOT_URL = "http://patient_contoll_telegram:5005/notify"

# {patient_id: {"channel_id": str, "write_api_key": str}}
_channel_cfg: dict[str, dict] = {}
_channel_cfg_lock = threading.Lock()

# Latest reading waiting to be sent: {patient_id: {"payload": dict, "queued_at": float}}
_queue: dict[str, dict] = {}
_queue_lock = threading.Lock()

_last_sent: dict[str, float] = {}
_last_sent_lock = threading.Lock()

# Latest Data Processor stats, added to the next reading: {patient_id: {metric: {"mean", "z_score"}}}
_latest_stats: dict[str, dict] = {}

_stats = {"sent": 0, "dropped": 0, "errors": 0, "queued": 0}
_stats_lock = threading.Lock()

app = Flask(__name__)
mqtt_config: dict = {}
mqtt_client: mqtt.Client | None = None


def fetch_catalog_config() -> dict:
    for attempt in range(10):
        try:
            resp = requests.get(
                f"{HEALTH_CATALOG_URL}/config/thingspeak_forwarder", timeout=5
            )
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:
            log.warning("Catalog not ready (attempt %d/10): %s", attempt + 1, exc)
            time.sleep(3)
    raise RuntimeError("Cannot reach Health Catalog after 10 attempts")


def fetch_patient_thingspeak_cfg(patient_id: str) -> dict | None:
    """ThingSpeak channel config of a patient from the catalog (cached), or None if not configured."""
    with _channel_cfg_lock:
        if patient_id in _channel_cfg:
            return _channel_cfg[patient_id]

    try:
        resp = requests.get(
            f"{HEALTH_CATALOG_URL}/patients/{patient_id}/thingspeak", timeout=5
        )
        if resp.status_code == 404:
            log.info("Patient %s has no ThingSpeak channel configured.", patient_id)
            return None
        resp.raise_for_status()
        cfg = resp.json()
        with _channel_cfg_lock:
            _channel_cfg[patient_id] = cfg
        log.info("ThingSpeak config loaded for patient %s: channel %s",
                 patient_id, cfg.get("channel_id"))
        return cfg
    except Exception as exc:
        log.error("Failed to fetch ThingSpeak config for %s: %s", patient_id, exc)
        return None


def _build_thingspeak_payload(write_api_key: str, sensor_data: dict) -> dict:
    """Map a sensor reading or Data Processor stats payload to ThingSpeak fields."""
    body = {"api_key": write_api_key}

    for metric, field in FIELD_MAP.items():
        value = sensor_data.get(metric)

        if value is None and "stats" in sensor_data:
            hr_stats = sensor_data["stats"].get("heart_rate")
            # isinstance guard: 0.0 is not treated as missing
            if isinstance(hr_stats, dict):
                if metric == "rolling_mean_hr":
                    value = hr_stats.get("mean")
                elif metric == "z_score_hr":
                    value = hr_stats.get("z_score")

        if value is not None:
            try:
                body[field] = round(float(value), 4)
            except (ValueError, TypeError):
                log.debug("Skipping non-numeric value for %s: %r", metric, value)

    # Anomaly summary in ThingSpeak's status field (max 255 chars)
    if sensor_data.get("anomalies"):
        body["status"] = ("ALERT:" + ",".join(
            f"{a.get('metric')}(z={a.get('z_score')})"
            for a in sensor_data["anomalies"]
        ))[:255]

    return body


def send_to_thingspeak(patient_id: str, sensor_data: dict) -> bool:
    """POST sensor data to the patient's ThingSpeak channel; True on success."""
    cfg = fetch_patient_thingspeak_cfg(patient_id)
    if not cfg:
        return False

    body = _build_thingspeak_payload(cfg["write_api_key"], sensor_data)

    if len(body) <= 1:
        log.debug("No field data for patient %s, skipping ThingSpeak write.", patient_id)
        return False

    try:
        resp = requests.post(THINGSPEAK_API_URL, data=body, timeout=10)
        resp.raise_for_status()
        result = resp.json()

        # ThingSpeak returns entry_id=0 on rate-limit or duplicate timestamp
        entry_id = result.get("entry_id", 0) if isinstance(result, dict) else int(result)
        if entry_id == 0:
            log.warning(
                "ThingSpeak rejected write for patient %s (entry_id=0). "
                "Possible duplicate timestamp or rate limit hit.",
                patient_id,
            )
            with _stats_lock:
                _stats["errors"] += 1
            return False

        log.info("ThingSpeak write OK — patient=%s channel=%s entry_id=%s",
                 patient_id, cfg.get("channel_id"), entry_id)
        with _stats_lock:
            _stats["sent"] += 1

        notify_nodered(patient_id, sensor_data, entry_id)

        notify_telegram(patient_id, sensor_data, entry_id)

        return True

    except requests.HTTPError as exc:
        log.error("ThingSpeak HTTP error for patient %s: %s", patient_id, exc)
    except requests.Timeout:
        log.error("ThingSpeak timeout for patient %s", patient_id)
    except Exception as exc:
        log.exception("Unexpected ThingSpeak error for patient %s: %s", patient_id, exc)

    with _stats_lock:
        _stats["errors"] += 1
    return False


def notify_nodered(patient_id: str, sensor_data: dict, entry_id: int) -> None:
    """Send a confirmed ThingSpeak write to the Node-RED HTTP-In endpoint (fire-and-forget)."""
    cfg = fetch_patient_thingspeak_cfg(patient_id)
    body = {
        "patient_id":            patient_id,
        "entry_id":              entry_id,
        "sent_at":               datetime.now(timezone.utc).isoformat(),
        "thingspeak_channel_id": (cfg or {}).get("channel_id"),
    }

    for metric in FIELD_MAP:
        if metric in sensor_data:
            body[metric] = sensor_data[metric]
        elif metric in ("rolling_mean_hr", "z_score_hr"):
            hr_stats = sensor_data.get("stats", {}).get("heart_rate")
            if isinstance(hr_stats, dict):
                key = "mean" if metric == "rolling_mean_hr" else "z_score"
                val = hr_stats.get(key)
                if val is not None:
                    body[metric] = val

    if sensor_data.get("anomalies"):
        body["anomalies"] = sensor_data["anomalies"]

    def _post():
        try:
            resp = requests.post(NODERED_URL, json=body, timeout=5)
            if resp.ok:
                log.debug("Node-RED notified for patient %s (entry_id=%s)", patient_id, entry_id)
            else:
                log.warning("Node-RED returned %s for patient %s", resp.status_code, patient_id)
        except requests.Timeout:
            log.warning("Node-RED notification timed out for patient %s", patient_id)
        except requests.ConnectionError:
            # Node-RED may not be up yet during startup: log at debug only
            log.debug("Node-RED unreachable for patient %s, skipping notification", patient_id)
        except Exception as exc:
            log.error("Unexpected error notifying Node-RED for patient %s: %s", patient_id, exc)

    threading.Thread(target=_post, daemon=True).start()


def notify_telegram(patient_id: str, sensor_data: dict, entry_id: int) -> None:
    """Send a confirmed ThingSpeak write to the patient bot REST endpoint (summary, plus an alert if there are anomalies)."""
    cfg = fetch_patient_thingspeak_cfg(patient_id)
    channel_id = (cfg or {}).get("channel_id")
    sent_at = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")

    lines = [f"📊 *Health Update — {patient_id}*", f"_Recorded at {sent_at}_", ""]

    hr   = sensor_data.get("heart_rate")
    temp = sensor_data.get("body_temperature")
    sys_ = sensor_data.get("blood_pressure_systolic")
    dia  = sensor_data.get("blood_pressure_diastolic")
    mean = sensor_data.get("rolling_mean_hr")
    zsc  = sensor_data.get("z_score_hr")

    if mean is None or zsc is None:
        hr_stats = sensor_data.get("stats", {}).get("heart_rate")
        if isinstance(hr_stats, dict):
            mean = mean if mean is not None else hr_stats.get("mean")
            zsc  = zsc  if zsc  is not None else hr_stats.get("z_score")

    if hr   is not None: lines.append(f"  Heart Rate:    *{hr} bpm*")
    if temp is not None: lines.append(f"  Temperature:   *{temp} °C*")
    if sys_ is not None: lines.append(f"  Blood Pressure: *{sys_}/{dia} mmHg*")
    if mean is not None: lines.append(f"  15-min Mean HR: *{mean} bpm*")
    if zsc  is not None: lines.append(f"  HR Z-score:     *{zsc}*")

    if channel_id:
        lines.append("")
        lines.append(f"🔗 [View charts](https://thingspeak.com/channels/{channel_id})")

    is_alert = bool(sensor_data.get("anomalies"))
    anomalies = sensor_data.get("anomalies", [])

    if is_alert:
        alert_lines = [f" *ALERT — {patient_id}*", ""]
        for a in anomalies:
            sev   = (a.get("severity") or "unknown").upper()
            msg = "High risk" if sev == "HIGH" else "Moderate risk" if sev == "MEDIUM" else "Low risk"
            alert_lines.append(
                f"{msg} *{a.get('metric')}* — value: {a.get('value')}, "
                f"z-score: {a.get('z_score')} ({sev})"
            )
        alert_lines.append("")
        alert_lines.append("Please check the Clinician Portal immediately.")
        alert_message = "\n".join(alert_lines)
    else:
        alert_message = None

    normal_message = "\n".join(lines)

    def _post_message(message: str, is_alrt: bool):
        body = {
            "patient_id": patient_id,
            "entry_id":   entry_id,
            "sent_at":    datetime.now(timezone.utc).isoformat(),
            "message":    message,
            "is_alert":   is_alrt,
            "anomalies":  anomalies if is_alrt else [],
        }
        try:
            resp = requests.post(PATIENT_BOT_URL, json=body, timeout=5)
            if resp.ok:
                log.debug("Telegram notified for patient %s (alert=%s)", patient_id, is_alrt)
            else:
                log.warning("Patient bot returned %s for patient %s", resp.status_code, patient_id)
        except requests.Timeout:
            log.warning("Telegram notification timed out for patient %s", patient_id)
        except requests.ConnectionError:
            log.debug("Patient bot unreachable for patient %s, skipping", patient_id)
        except Exception as exc:
            log.error("Unexpected error notifying Telegram for patient %s: %s", patient_id, exc)

    threading.Thread(target=_post_message, args=(normal_message, False), daemon=True).start()

    if is_alert and alert_message:
        threading.Thread(target=_post_message, args=(alert_message, True), daemon=True).start()


def _sender_loop():
    """Background thread that sends pending readings when each channel's 15 s cooldown has elapsed (latest reading wins)."""
    log.info("ThingSpeak sender thread started (interval=%ds)", WRITE_INTERVAL_SEC)
    while True:
        time.sleep(QUEUE_POLL_INTERVAL)
        now = time.time()

        with _queue_lock:
            candidates = list(_queue.keys())

        for patient_id in candidates:
            with _last_sent_lock:
                last = _last_sent.get(patient_id, 0)

            if (now - last) < WRITE_INTERVAL_SEC:
                continue

            # Pop atomically so a concurrent _enqueue cannot race us
            with _queue_lock:
                pending = _queue.pop(patient_id, None)

            if not pending:
                continue

            wait_ms = int((now - pending["queued_at"]) * 1000)
            log.debug("Flushing queued reading for patient %s (waited %dms)",
                      patient_id, wait_ms)

            success = send_to_thingspeak(patient_id, pending["payload"])
            if success:
                with _last_sent_lock:
                    _last_sent[patient_id] = time.time()


def _enqueue(patient_id: str, payload: dict) -> None:
    """Send a reading at once if the cooldown has elapsed, otherwise keep it as the pending one (latest wins)."""
    with _stats_lock:
        _stats["queued"] += 1

    now = time.time()
    with _last_sent_lock:
        last = _last_sent.get(patient_id, 0)

    if (now - last) >= WRITE_INTERVAL_SEC:
        success = send_to_thingspeak(patient_id, payload)
        if success:
            with _last_sent_lock:
                _last_sent[patient_id] = time.time()
    else:
        with _queue_lock:
            if patient_id in _queue:
                with _stats_lock:
                    _stats["dropped"] += 1
            _queue[patient_id] = {"payload": payload, "queued_at": now}
        remaining = WRITE_INTERVAL_SEC - (now - last)
        log.debug("Patient %s queued (%.1fs until next send)", patient_id, remaining)


def on_connect(client, userdata, flags, rc, properties=None):
    """Broker connection callback (paho-mqtt CallbackAPIVersion.VERSION2)."""
    if rc == 0 or rc == "Success":
        sensor_topic = mqtt_config.get("subscribe_topic_sensors", "iothealth/+/sensors")
        stats_topic  = mqtt_config.get("subscribe_topic_stats",   "iothealth/+/stats")
        client.subscribe(sensor_topic, qos=1)
        client.subscribe(stats_topic,  qos=1)
        log.info("MQTT connected. Subscribed to %s and %s", sensor_topic, stats_topic)
    else:
        log.error("MQTT connection failed, code=%s", rc)


def on_message(client, userdata, msg):
    try:
        payload    = json.loads(msg.payload.decode())
        patient_id = payload.get("patient_id") or _patient_from_topic(msg.topic)
        if not patient_id:
            log.warning("Cannot determine patient_id from topic %s", msg.topic)
            return

        # Data Processor stats (field5/field6) are not sent alone, otherwise they create rows
        # without vital signs that replace readings in the queue: they are saved and added
        # to the next sensor reading, so every row has all 6 fields.
        if msg.topic.endswith("/stats"):
            _latest_stats[patient_id] = payload.get("stats", {})
            return
        if patient_id in _latest_stats:
            payload = {**payload, "stats": _latest_stats[patient_id]}

        _enqueue(patient_id, payload)
    except json.JSONDecodeError as exc:
        log.error("Bad JSON on %s: %s", msg.topic, exc)
    except Exception as exc:
        log.exception("Unexpected error handling MQTT message: %s", exc)


def _patient_from_topic(topic: str) -> str | None:
    """Extract patient ID from topic pattern iothealth/<patient_id>/..."""
    parts = topic.split("/")
    return parts[1] if len(parts) >= 2 else None


def setup_mqtt(broker_host: str, broker_port: int) -> mqtt.Client:
    client = mqtt.Client(
        client_id="thingspeak_forwarder",
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
    )
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(broker_host, broker_port, keepalive=60)
    client.loop_start()
    return client


@app.get("/health")
def health():
    return jsonify({"status": "ok", "service": "thingspeak_forwarder"})


@app.get("/status")
def status():
    """Operational metrics — queue depth, counters, last-sent timestamps."""
    with _stats_lock:
        s = dict(_stats)
    with _queue_lock:
        pending = list(_queue.keys())
    with _last_sent_lock:
        last_sent = {
            pid: datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()
            for pid, ts in _last_sent.items()
        }
    return jsonify({
        "service":          "thingspeak_forwarder",
        "write_interval":   WRITE_INTERVAL_SEC,
        "counters":         s,
        "queue_depth":      len(pending),
        "pending_patients": pending,
        "last_sent":        last_sent,
    })


@app.post("/patients/<patient_id>/flush")
def flush(patient_id: str):
    """Force-flush a queued reading, ignoring the cooldown (useful for testing)."""
    with _queue_lock:
        entry = _queue.pop(patient_id, None)
    if not entry:
        return jsonify({"flushed": False, "reason": "no pending data"}), 404

    success = send_to_thingspeak(patient_id, entry["payload"])
    if success:
        with _last_sent_lock:
            _last_sent[patient_id] = time.time()
    return jsonify({"flushed": success, "patient_id": patient_id})


@app.delete("/patients/<patient_id>/channel-cache")
def clear_channel_cache(patient_id: str):
    """Force re-fetch of ThingSpeak channel config from the Health Catalog."""
    with _channel_cfg_lock:
        _channel_cfg.pop(patient_id, None)
    return jsonify({"cleared": True, "patient_id": patient_id})


def main():
    global mqtt_config, mqtt_client, NODERED_URL

    log.info("ThingSpeak Forwarder starting …")
    cfg = fetch_catalog_config()
    mqtt_config  = cfg.get("mqtt", {})
    # Node-RED endpoint from the catalog (default if missing)
    portal_url = cfg.get("services", {}).get("clinician_portal")
    if portal_url:
        NODERED_URL = f"{portal_url}/thingspeak/update"
    log.info("Node-RED notifications sent to %s", NODERED_URL)
    broker_host  = mqtt_config.get("broker_host", "message_broker")
    broker_port  = int(mqtt_config.get("broker_port", 1883))

    mqtt_client = setup_mqtt(broker_host, broker_port)

    t = threading.Thread(target=_sender_loop, daemon=True)
    t.start()

    log.info("REST API listening on port %d", REST_PORT)
    app.run(host="0.0.0.0", port=REST_PORT)


if __name__ == "__main__":
    main()