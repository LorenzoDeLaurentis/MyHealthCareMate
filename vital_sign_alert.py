import time
import json
import requests
import os
from datetime import datetime
from zoneinfo import ZoneInfo
from MyMQTT import *


consecutive_readings = 3  # out of threshold for 3 consecutive readings
alert_seconds = 300  # max one alert every 5 min per sensor

class VitalSignAlertManager:
    def __init__(self, clientID, broker, port, catalog_url, topics):
        self.catalog_url = catalog_url
        self.clientID = clientID
        self.broker = broker
        self.port = port
        self.topics = topics
        
        self.mqtt_client = MyMQTT(self.clientID, self.broker, self.port, self)
        self.topic = self.topics["sensors"]
        
        self.out_count = {}
        self.last_alert = {}


    def startClient(self):
        self.mqtt_client.start()
        self.mqtt_client.mySubscribe(self.topic)
        print(f"Vital Sign Alert Manager started and subscribed to '{self.topic}'!")

    def stopClient(self):
        self.mqtt_client.stop()
        print("Vital Sign Alert Manager stopped!")


    def get_patient_by_sensor(self, sensor_id):
        """Return the patient that owns sensor_id (catalog REST API), or None."""
        try:
            url = f"{self.catalog_url}/patient_by_sensor"
            params = {"sensorID":sensor_id}
            response = requests.get(url, params=params)

            if response.status_code == 200:
                patient_data = response.json()
                return patient_data
            elif response.status_code == 404:
                print(f"[ERROR] Unrecognized sensorID '{sensor_id}'. This sensor is not present.")
                return None
            else:
                print(f"[ERROR] Catalog returned status code {response.status_code}")
                return None

        except Exception as e:
            print(f"[ERROR] Failed to connect to Catalog via REST: {e}")
            return None


    def notify(self, topic, payload):
        """Handle one sensor reading: find the patient by sensorID and check each vital sign against its thresholds."""

        print(f"\n[DEBUG] Received message on topic: {topic}")

        if payload is None:
            print("[WARNING Received empty or None payload form MQTT]")
            return
       
        message = None
        try:
            
            if isinstance(payload, bytes):
                payload = payload.decode('utf-8')

            if isinstance(payload, str):
                message = payload

            else:
                raise TypeError(f"Unsupported payload type: {type(payload).__name__}")


            if isinstance(payload, str):
                message = json.loads(message)


        except json.JSONDecodeError as e:
            print(f"[ERROR] Failed to parse JSON: {e}")
            print(f"[ERROR] Payload was raw: {payload}")
            return


        if not isinstance(message, dict):
            raise ValueError(
                f"MQTT message must be a JSON object, got "
                f"{type(message).__name__}"
            )

        print(f"[DEBUG] Message content: {message}")


        sensor_id = message.get("sensorID")
        if not sensor_id:
            missing_message = "missing sensorID"
            print(f"[WARNING] {missing_message}: {message}")

            self.mqtt_client.myPublish(
                self.topics["unknown_sensor"],
                {
                    "status": "error",
                    "message": missing_message,
                    "received_topic": topic,
                    "payload": message
                }
            )
            return

        patient = self.get_patient_by_sensor(sensor_id)

        if patient is None:
            missing_message = f"missing sensorID: {sensor_id}"
            print(f"[WARNING] {missing_message}")

            self.mqtt_client.myPublish(
                self.topics["unknown_sensor"],
                {
                    "status": "error",
                    "message": missing_message,
                    "sensorID": sensor_id,
                    "received_topic": topic
                }
            )
            return

        print(
            f"[DEBUG] Sensor {sensor_id} belongs to patient "
            f"{patient.get('name', 'unknown')}"
        )


        thresholds = patient.get("thresholds")

        if not thresholds:
            print(
                f"[WARNING] Sensor {sensor_id} found but no thresholds are present"
            )
            return


        # Alert time is HH:MM:SS (the sensor sends ISO-8601 in Italian time)
        try:
            timestamp = datetime.fromisoformat(message["timestamp"]).strftime("%H:%M:%S")
        except (KeyError, TypeError, ValueError):
            timestamp = datetime.now(ZoneInfo("Europe/Rome")).strftime("%H:%M:%S")

        temperature = message.get("body_temperature")
        heart_rate = message.get("heart_rate")
        systolic = message.get("blood_pressure_systolic")
        diastolic = message.get("blood_pressure_diastolic")

        print(f"[DEBUG] Sensor {sensor_id}: "
              f"HR = {heart_rate}, TEMP = {temperature}, SYS = {systolic}, DIA = {diastolic}")


        chat_id = patient.get("chatID")

        self.check_threshold("heart_rate", heart_rate, thresholds.get("heart_rate"), sensor_id, timestamp, chat_id)
        self.check_threshold("body_temperature", temperature, thresholds.get("body_temperature"), sensor_id, timestamp, chat_id)
        self.check_threshold("blood_pressure_systolic", systolic, thresholds.get("blood_pressure_systolic"), sensor_id, timestamp, chat_id)
        self.check_threshold("blood_pressure_diastolic", diastolic, thresholds.get("blood_pressure_diastolic"), sensor_id, timestamp, chat_id)


    def check_threshold(self, vital_name, value, limits, sensor_id, timestamp, chat_id):
        """Compares value against min/max limits and publishes an alert if breached."""


        if value is None:
            print(f"[WARNING] Missing value for {vital_name} from sensor {sensor_id}")
            return

        try:
            value = float(value)
        except(TypeError, ValueError):
            print(f"[WARNING] Invalid value for {vital_name} from sensor {sensor_id}: {value}")
            return

        if limits is None:
            print(f"[WARNING] No limits configured for {vital_name} and sensor {sensor_id}")
            return


        min_val = limits.get("min")
        max_val = limits.get("max")
        alert_msg = None


        if max_val is not None and value > max_val:
            alert_msg = f"[{timestamp}] Alert! Sensor {sensor_id} {vital_name} too high ({value} > max {max_val})"

        elif min_val is not None and value < min_val:
            alert_msg = f"[{timestamp}] Alert! Sensor {sensor_id} {vital_name} too low ({value} < min {min_val})"

        else:
            print(f"{vital_name}: {value} is normal (range: {min_val}-{max_val})")

            self.out_count[(sensor_id, vital_name)] = 0
            return


        # Alert only after consecutive_readings readings out of threshold,
                    # and at most one alert every alert_seconds per sensor and vital sign
        key = (sensor_id, vital_name)
        self.out_count[key] = self.out_count.get(key,0)+1
        if self.out_count[key] < consecutive_readings:
            return
        if time.time() - self.last_alert.get(key,0) < alert_seconds:
            return
        self.last_alert[key] = time.time()  


        if chat_id is None:
            print(f"[WARNING] No chatID found for sensor {sensor_id}. Alert cannot be sent to the patient")
            return


        alert_topic = self.topics["patient_alert"].replace("+", str(chat_id))
        alert_payload = {
            "chatID": chat_id,
            "sensorID": sensor_id,
            "vital_sign": vital_name,
            "value": value,
            "timestamp": timestamp,
            "msg": alert_msg
        }
        self.mqtt_client.myPublish(alert_topic, alert_payload)
        print(f"[ALERT PUBLISHED] {alert_msg}")


    def runAlert(self):
        self.startClient()
        try:
            print("[INFO] Vital Sign Alert Manager running... waiting for sensor data")

            while True:
                time.sleep(1)

        except KeyboardInterrupt:
            print("\n[INFO] Shutting down...")
            self.stopClient()


def fetch_catalog_config(catalog_url, service_name):
    """Retrieve broker and topic config from the catalog, with retries."""
    for attempt in range(10):
        try:
            resp = requests.get(f"{catalog_url}/config", params={"service": service_name}, timeout=5)
            resp.raise_for_status()
            cfg = resp.json().get("mqtt")
            print(f"[INFO] Catalog config loaded for {service_name}: {cfg}")
            return cfg
        
        except Exception as exc:
            print(f"[WARNING] Catalog not ready for {service_name} (attempt {attempt + 1}/10): {exc}")
            time.sleep(3)

    raise RuntimeError(f"Cannot reach Health Catalog for {service_name} after 10 attempts")


if __name__ == "__main__":
    conf = json.load(open("conf.json"))
    catalog_url = os.getenv("CATALOG_URL", conf["catalog_url"])

    mqtt_config = fetch_catalog_config(catalog_url, "vital_sign_alert")

    broker = mqtt_config["broker_host"]
    port = mqtt_config["broker_port"]
    topics = mqtt_config["topics"]
    clientID = "VitalSignAlert_Service"

    print(f"[INFO] Starting VitalSignAlertManager with broker={broker}:{port}")
    manager = VitalSignAlertManager(clientID, broker, port, catalog_url, topics)
    manager.runAlert()
