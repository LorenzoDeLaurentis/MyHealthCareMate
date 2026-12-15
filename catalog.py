
try:
    import cherrypy as cherrypy
except ModuleNotFoundError:  # pragma: no cover - fallback for environments without CherryPy
    class _CherryPyCompat:
        class HTTPError(Exception):
            def __init__(self, status, message=None):
                self.status = status
                self.message = message
                super().__init__(message or status)

        class _Request:
            body = None
            method = None
            json = None

        class _Dispatch:
            @staticmethod
            def MethodDispatcher():
                return None

        class _Engine:
            def start(self):
                pass

            def block(self):
                pass

        class _Tree:
            @staticmethod
            def mount(*args, **kwargs):
                return None

        request = _Request()
        dispatch = _Dispatch()
        engine = _Engine()
        tree = _Tree()

    cherrypy = _CherryPyCompat()

import json
import logging
import requests
from datetime import datetime
from zoneinfo import ZoneInfo


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [Catalog] %(levelname)s: %(message)s",
)
log = logging.getLogger(__name__)


class CatalogService:
    exposed = True

    # Visit states: scheduled (no answer yet) -> accepted / rejected by the patient;
    # scheduled / accepted -> cancelled by the doctor; completed = report of a past visit
    VISIT_OPEN_STATUSES = ("scheduled", "accepted")
    VISIT_STATUSES = ("scheduled", "accepted", "rejected", "cancelled", "completed")

    def __init__(self, database_file):
        self.database_file = database_file
        with open(self.database_file, "r") as f:
            self.data = json.load(f)
        # Appointments and visits saved as "2026-07-25" are converted to DD-MM-YYYY
        for patient in self.data.get("patients", []):
            for item in patient.get("appointments", []) + patient.get("visits", []):
                if isinstance(item, dict) and "date" in item:
                    item["date"] = self.normalize_date(item["date"])
            # Visits saved before statuses existed are reports of past visits
            for visit in patient.get("visits", []):
                if isinstance(visit, dict):
                    visit.setdefault("status", "completed")
        self.devices = {}  # device registry (in memory): deviceID -> registration

        log.info("Catalog loaded from %s", database_file) 


    def save_database(self):
        try:
            with open(self.database_file, "w") as f:
                json.dump(self.data, f, indent=4)
            log.info("Database saved successfully")
        except Exception as e:
            log.error("Error saving database: %s", e)
            raise cherrypy.HTTPError(500, f"Database save failed: {e}")

    # Dates are DD-MM-YYYY; old data and browser date pickers use "2026-07-25"
    def parse_date(self, date):
        for fmt in ("%d-%m-%Y", "%Y-%m-%d", "%d/%m/%Y"):
            try:
                return datetime.strptime(str(date), fmt).date()
            except ValueError:
                pass
        return None

    # Back to DD-MM-YYYY; unreadable values (e.g. "TBD") are left unchanged
    def normalize_date(self, date):
        day = self.parse_date(date)
        return day.strftime("%d-%m-%Y") if day else date

    def find_patient_by_id(self, patient_id):
        for patient in self.data.get("patients", []):
            if str(patient.get("chatID")) == str(patient_id):
                return patient
        return None

    def sensor_in_use(self, sensor_id, except_chat_id=None):
        # True if another patient already has this sensorID (case and spaces ignored, "N/A" = no sensor)
        wanted = str(sensor_id or "").strip().lower()
        if not wanted or wanted == "n/a":
            return False
        for patient in self.data.get("patients", []):
            if except_chat_id is not None and str(patient.get("chatID")) == str(except_chat_id):
                continue
            if str(patient.get("sensorID") or "").strip().lower() == wanted:
                return True
        return False


    def config(self, service_name = None):
        # MQTT broker configuration and REST endpoints of the microservices

        try:
            config_data = self.data.get("config", {})
            mqtt_config = config_data.get("mqtt", {})

            if not mqtt_config:
                raise cherrypy.HTTPError(404, "MQTT configuration not found in catalog")

            return {"mqtt": mqtt_config, "services": config_data.get("services", {})}

        except Exception as e:
            raise cherrypy.HTTPError(500, f"Database save failed: {e}")


    def threshold(self):
        return {
            "heart_rate": {"min": 60, "max": 100},
            "body_temperature": {"min": 36.0, "max": 37.5},
            "blood_pressure_systolic": {"min": 90, "max": 140},
            "blood_pressure_diastolic": {"min": 60, "max": 90}
        }


    # Create a ThingSpeak channel for the patient on the doctor's account; returns
    # {"channel_id", "write_api_key", "read_api_key"} or None if it cannot be created
    def create_thingspeak_channel(self, doctor_name, sensor_id):
        if not sensor_id or sensor_id == "N/A":
            log.warning("ThingSpeak: no sensorID, channel not created")
            return None

        doctor = None
        for d in self.data.get("doctors", []):
            if str(d.get("name", "")).lower() == str(doctor_name).lower():
                doctor = d
                break
        if doctor is None:
            log.warning("ThingSpeak: doctor %s not found, channel not created", doctor_name)
            return None

        thingspeak = doctor.get("thingspeak") or {}
        user_api_key = thingspeak.get("user_api_key")
        if not user_api_key:
            log.warning("ThingSpeak: doctor %s has no user_api_key, channel not created", doctor_name)
            return None

        # Free ThingSpeak accounts allow 4 channels
        if len(thingspeak.get("channels", [])) >= 4:
            log.warning("ThingSpeak: doctor %s already has 4 channels, channel not created", doctor_name)
            return None

        # 4 vital signs + heart rate mean and z-score (Data Processor), name = sensorID
        # Public channel: patient (bot link) and doctor (Node-RED) see the charts without a key
        try:
            resp = requests.post("https://api.thingspeak.com/channels.json", data={
                "api_key": user_api_key,
                "name": sensor_id,
                "field1": "Heart rate (bpm)",
                "field2": "Body temperature (C)",
                "field3": "Systolic BP (mmHg)",
                "field4": "Diastolic BP (mmHg)",
                "field5": "Rolling mean HR (bpm)",
                "field6": "HR z-score",
                "public_flag": "true"
            }, timeout=10)
            resp.raise_for_status()
            channel = resp.json()
        except Exception as e:
            log.error("ThingSpeak: error creating channel for %s: %s", sensor_id, e)
            return None

        # ThingSpeak returns two keys: the one with write_flag true is the write key
        write_api_key = None
        read_api_key = None
        for key in channel.get("api_keys", []):
            if key.get("write_flag"):
                write_api_key = key.get("api_key")
            else:
                read_api_key = key.get("api_key")

        thingspeak.setdefault("channels", []).append(str(channel["id"]))
        doctor["thingspeak"] = thingspeak

        log.info("ThingSpeak: channel %s created for %s (doctor %s)", channel["id"], sensor_id, doctor_name)
        return {
            "channel_id": str(channel["id"]),
            "write_api_key": write_api_key,
            "read_api_key": read_api_key
        }


    def GET(self, *path, **params):
        if len(path) == 0:
            return "Catalog is online!"
        
        elif path[0] == "config":
            service_name = params.get("service", "unkonwn")
            return json.dumps(self.config(service_name))

        elif path and path[0].lower() in {"all_patients", "get_all_patients"}:
            doctor_name = params.get("doctor_name", None)
            patient_list = []
            for p in self.data["patients"]:
                if doctor_name is None or p.get("doctor") == doctor_name:
                    patient_list.append({
                        "name": p["name"],
                        "birthdate": p.get("birthdate", "N/A"),
                        "sensorID": p.get("sensorID", "N/A"),
                        "chatID": p["chatID"],
                        "condition": p.get("condition", "healthy")
                    })
            return json.dumps(patient_list)

        elif len(path) > 0 and path[0] == "search_patient":
            chatID = int(params.get("chatID"))
            for patient in self.data["patients"]:
                if patient["chatID"] == chatID:
                    return json.dumps(patient)
            raise cherrypy.HTTPError(404, "Patient not found")
        
        elif len(path) != 0 and path[0] == "get_reminders":
            chatID = int(params.get("chatID"))

            found = self.find_patient_by_id(chatID)


            if not found:
                raise cherrypy.HTTPError(404, "Patient not found")
            
            reminders = found.get("reminders", [])

            return json.dumps(reminders)


        elif len(path)!=0 and path[0] == "get_thresholds":
            sensorID = params.get("sensorID")
            chatID = params.get("chatID")

            found = False
            for p in self.data["patients"]:
                if (sensorID and p.get("sensorID") == sensorID) or (chatID and str(p.get("chatID")) == str(chatID)):
                    found = p
                    break
                
            if not found:
                raise cherrypy.HTTPError(404, "Patient not found")
            
            thresholds = found.get("thresholds")
            if not thresholds:
                raise cherrypy.HTTPError(500, "Internal Server Error: Threshold data missing for parient")
            
            return json.dumps(thresholds)


        elif len(path)!= 0  and path[0] == "get_appointments":
            chatID = int(params.get("chatID"))

            p = self.find_patient_by_id(chatID)
            if not p:
                raise cherrypy.HTTPError(404, "Patient not found")
            response = {
                "doctor": p.get("doctor"),
                "appointments": p.get("appointments", [])
            }
            return json.dumps(response)


        elif path[0] == "get_pending_requests":
            # Node-RED: optional filter by doctor
            doctor_name = params.get("doctor_name", None)
            pending = []
            for p in self.data["patients"]:
                if doctor_name is not None and p.get("doctor") != doctor_name:
                    continue
                for app in p.get("appointments", []):
                    if isinstance(app, dict) and app.get("status") == "pending":
                        pending.append({
                            "name": p["name"],
                            "chatID": p["chatID"],
                            "reason": app.get("reason", "N/A")
                        })
            return json.dumps(pending)


        elif  path[0] == "get_confirmed_appointments":
            # Node-RED: optional filter by doctor
            doctor_name = params.get("doctor_name", None)
            today = datetime.now(ZoneInfo("Europe/Rome")).date()
            confirmed = []
            for p in self.data["patients"]:
                if doctor_name is not None and p.get("doctor") != doctor_name:
                    continue
                appointments_list = p.get("appointments", [])
                for app in appointments_list:
                    # New format: dict with status
                    if isinstance(app, dict) and app.get("status") == "confirmed":
                        date = app.get("date", "TBD")
                        time = app.get("time", "TBD")
                        reason = app.get("reason", "")

                    # Old format: date string only
                    elif isinstance(app, str):
                        date = app
                        time = "TBD"
                        reason = ""
                    else:
                        continue

                    # Hide past appointments (unreadable dates stay visible)
                    day = self.parse_date(date)
                    if day is not None and day < today:
                        continue

                    confirmed.append((day or datetime.max.date(), time, {
                        "date": self.normalize_date(date),
                        "day": self.normalize_date(date),
                        "time": time,
                        "name": p["name"],
                        "reason": reason
                    }))

            if len(confirmed) == 0:
                no_appointments = [{
                    "date": "-",
                    "day": "-",
                    "time": "-",
                    "name": "No upcoming appointments",
                    "reason": ""
                }]
                return json.dumps(no_appointments)

            # Sorted by date and time, nearest first
            confirmed.sort(key=lambda c: (c[0], c[1]))
            return json.dumps([c[2] for c in confirmed])
        
        # All patients, filtered by doctor if the parameter is given
        elif path[0] == "get_all_patients":
            doctor_name = params.get("doctor_name", None) 
            
            patient_list = []
            for p in self.data["patients"]:
                if doctor_name is None or p.get("doctor") == doctor_name:
                    patient_list.append({
                        "name": p["name"],
                        "birthdate": p.get("birthdate", "N/A"),
                        "sensorID": p.get("sensorID", "N/A"),
                        "chatID": p["chatID"]
                    })
            return json.dumps(patient_list)

        # GET /patients/<sensorID or chatID>/thingspeak (thingspeak_forwarder)
        elif len(path) == 3 and path[0] == "patients" and path[2] == "thingspeak":
            patient = None
            for p in self.data["patients"]:
                if p.get("sensorID") == path[1] or str(p.get("chatID")) == path[1]:
                    patient = p
                    break
            if patient is None:
                raise cherrypy.HTTPError(404, "Patient not found")

            channel = patient.get("thingspeak") or {}
            if not channel.get("channel_id") or not channel.get("write_api_key"):
                raise cherrypy.HTTPError(404, "No ThingSpeak channel configured for this patient")
            return json.dumps({"channel_id": channel["channel_id"], "write_api_key": channel["write_api_key"]})

        # Visit reports of a patient (Node-RED)
        elif path[0] == "get_visits":
            patient = self.find_patient_by_id(params.get("chatID"))
            if patient is None:
                raise cherrypy.HTTPError(404, "Patient not found")
            return json.dumps(patient.get("visits", []))

        # Visits booked from today on, with their status, so the doctor sees rejections (Node-RED)
        elif path[0] == "get_upcoming_visits":
            doctor_name = params.get("doctor_name", None)
            today = datetime.now(ZoneInfo("Europe/Rome")).date()
            upcoming = []
            for p in self.data["patients"]:
                if doctor_name is not None and p.get("doctor") != doctor_name:
                    continue
                for v in p.get("visits", []):
                    if not isinstance(v, dict) or v.get("status") not in self.VISIT_OPEN_STATUSES + ("rejected",):
                        continue
                    day = self.parse_date(v.get("date"))
                    if day is not None and day < today:
                        continue
                    upcoming.append((day or datetime.max.date(), v.get("time", ""), {
                        "chatID": p["chatID"],
                        "name": p["name"],
                        "visitID": v.get("visitID"),
                        "date": v.get("date", "TBD"),
                        "time": v.get("time", "TBD"),
                        "reason": v.get("reason", ""),
                        "status": v.get("status")
                    }))
            if not upcoming:
                return json.dumps([{"name": "No upcoming visits", "date": "-", "time": "-", "reason": "", "status": ""}])
            upcoming.sort(key=lambda u: (u[0], u[1]))
            return json.dumps([u[2] for u in upcoming])

        # Doctors (used by the bot to check the doctor's name)
        elif path[0] == "get_doctors":
            doctors = []
            for d in self.data.get("doctors", []):
                doctors.append({
                    "doctorID": d.get("doctorID"),
                    "name": d.get("name")
                })
            return json.dumps(doctors)

        elif len(path) != 0 and path[0] == "patient_by_sensor":
            sensorID = params.get("sensorID")

            if not sensorID:
                raise cherrypy.HTTPError(400, "sensorID parameter required")

            for patient in self.data.get("patients", []):
                if patient.get("sensorID") == sensorID:
                    return json.dumps(patient)
            raise cherrypy.HTTPError(404, "Patient with that sensorID is not found")

        # Devices that refreshed in the last 120 s 
        elif path[0] == "get_devices":
            now = datetime.now().timestamp()
            devices = [d for d in self.devices.values() if now - d["last_update"] <= 120]
            if params.get("type"):
                devices = [d for d in devices if d.get("type") == params["type"]]
            if params.get("sensorID"):
                devices = [d for d in devices if params["sensorID"] in d.get("sensors", [])]
            return json.dumps(devices)

        elif len(path) > 0 and path[0] == "patients":
            return json.dumps(self.data.get("patients", []))


        else:
            raise cherrypy.HTTPError(400, "Bad request")


    def POST(self, *path, **params):
        # Register a new patient
        if path[0] == "add_patient":

            raw_body = cherrypy.request.body.read()
            body = json.loads(raw_body)


            chat_id = int(body.get("chatID"))

            name = body.get("name")
            birthdate = body.get("birthdate", "N/A")
            doctor = body.get("doctor", "N/A")
            sensor_id = body.get("sensorID", "N/A")

            for p in self.data["patients"]:
                if p.get("chatID") == chat_id:
                    return "Patient with this ID alreay exist"

            # One sensor per patient: a shared sensorID would mix readings, alerts and channels
            if self.sensor_in_use(sensor_id):
                raise cherrypy.HTTPError(409, f"Sensor {sensor_id} is already used by another patient")

            new_patient = {
                "chatID": chat_id,
                "name": name,
                "birthdate": birthdate,
                "doctor": doctor,
                "sensorID": sensor_id,
                "thresholds": self.threshold(), 
                "reminders": [],
                "appointments": []
            }

            # ThingSpeak channel on the doctor's account:
            channel = self.create_thingspeak_channel(doctor, sensor_id)
            if channel:
                new_patient["thingspeak"] = channel

            self.data["patients"].append(new_patient)
            self.save_database()

            return "patient added"


        elif path[0] == "add_reminder":
            body = json.loads(cherrypy.request.body.read())
            chatID = int(body["chatID"])
            new_rem = {"medicine_name": body["medicine_name"], "time": body["time"]}
            
            for p in self.data["patients"]:
                if p["chatID"] == chatID:
                    if "reminders" not in p: p["reminders"] = []
                    p["reminders"].append(new_rem)
                with open(self.database_file, "w") as f:
                    json.dump(self.data, f, indent=4)
                    
            self.save_database()
            return "OK"


        elif path[0] == "add_appointment":
            body = json.loads(cherrypy.request.body.read())
            chatID = int(body["chatID"])
            new_app = {
                "date": self.normalize_date(body["date"]),
                "reason": body["reason"],
                "time": body["time"],
                "status": body["status"]
            }
            for p in self.data["patients"]:
                if p["chatID"] == chatID:
                    if "appointments" not in p: p["appointments"] = []
                    p["appointments"].append(new_app)
                    break
            
            with open(self.database_file, "w") as f:
                json.dump(self.data, f, indent=4)
            return "OK"

        elif path[0] == "get_all_patients":
            patient_list = []
            for p in self.data["patients"]:
                patient_list.append({
                    "name": p["name"],
                    "birthdate": p.get("birthdate", "N/A"),
                    "sensorID": p.get("sensorID", "N/A"),
                    "chatID": p["chatID"]
                })
            return json.dumps(patient_list)

        elif path[0] == "register_device":
            body = json.loads(cherrypy.request.body.read())
            if not body.get("deviceID"):
                raise cherrypy.HTTPError(400, "deviceID required")
            body["last_update"] = datetime.now().timestamp()
            self.devices[body["deviceID"]] = body
            return json.dumps({"status": "registered", "deviceID": body["deviceID"]})

        # Doctor login (Node-RED): checks username/password in the doctors section
        elif path[0] == "login_doctor":
            body = json.loads(cherrypy.request.body.read())
            username = body.get("username")
            password = body.get("password")

            for d in self.data.get("doctors", []):
                if d.get("username") == username and d.get("password") == password:
                    return json.dumps({
                        "doctorID": d.get("doctorID"),
                        "name": d.get("name")
                    })
            raise cherrypy.HTTPError(401, "Wrong username or password")

        # Add a visit with a new visitID (v1, v2, ...) (Node-RED)
        elif path[0] == "add_visit":
            body = json.loads(cherrypy.request.body.read())
            patient = self.find_patient_by_id(body.get("chatID"))
            if patient is None:
                raise cherrypy.HTTPError(404, "Patient not found")

            visits = patient.setdefault("visits", [])
            numbers = [int(v["visitID"][1:]) for v in visits if str(v.get("visitID", "")).startswith("v") and v["visitID"][1:].isdigit()]
            # Date from today on = booked visit (the bot notifies the patient), past date = report
            day = self.parse_date(body.get("date", ""))
            today = datetime.now(ZoneInfo("Europe/Rome")).date()
            new_visit = {
                "visitID": "v" + str(max(numbers, default=0) + 1),
                "date": self.normalize_date(body.get("date", "")),
                "time": body.get("time", ""),
                "reason": body.get("reason", ""),
                "diagnosis": body.get("diagnosis", ""),
                "therapy": body.get("therapy", ""),
                "notes": body.get("notes", ""),
                "doctor": patient.get("doctor", ""),
                "status": "completed" if day is not None and day < today else "scheduled"
            }
            visits.append(new_visit)
            self.save_database()
            return json.dumps(new_visit)


    def PUT(self, *path, **params):

        # Edit the visit with the given visitID (Node-RED)
        if path[0] == "update_visit":
            body = json.loads(cherrypy.request.body.read())
            patient = self.find_patient_by_id(body.get("chatID"))
            if patient is None:
                raise cherrypy.HTTPError(404, "Patient not found")

            for v in patient.get("visits", []):
                if v.get("visitID") == body.get("visitID"):
                    for key in ("date", "time", "reason", "diagnosis", "therapy", "notes"):
                        if key in body:
                            v[key] = self.normalize_date(body[key]) if key == "date" else body[key]
                    self.save_database()
                    return json.dumps(v)
            raise cherrypy.HTTPError(404, "Visit not found")

        # Change the status of a booked visit: accepted / rejected by the patient (Telegram), cancelled by the doctor (Node-RED)
        # body: {"chatID", "visitID", "status", "by": "patient"/"doctor", "motivation" (optional)}
        elif path[0] == "update_visit_status":
            body = json.loads(cherrypy.request.body.read())
            patient = self.find_patient_by_id(body.get("chatID"))
            if patient is None:
                raise cherrypy.HTTPError(404, "Patient not found")

            new_status = body.get("status")
            if new_status not in ("accepted", "rejected", "cancelled"):
                raise cherrypy.HTTPError(400, f"Unknown visit status '{new_status}'")

            for v in patient.get("visits", []):
                if v.get("visitID") == body.get("visitID"):
                    # Only an open visit can be answered or cancelled
                    if v.get("status") not in self.VISIT_OPEN_STATUSES:
                        raise cherrypy.HTTPError(409, f"Visit is already {v.get('status')}")
                    v["status"] = new_status
                    v["status_by"] = body.get("by", "")
                    v["status_updated"] = datetime.now(ZoneInfo("Europe/Rome")).strftime("%d-%m-%Y %H:%M")
                    if body.get("motivation"):
                        v["status_motivation"] = body["motivation"]
                    self.save_database()
                    return json.dumps(v)
            raise cherrypy.HTTPError(404, "Visit not found")

        # Clinical profile (Node-RED): patient condition + min/max thresholds of the vital signs;
        # the condition is read by sensor_connector, the thresholds by vital_sign_alert
        elif path[0] == "update_clinical_profile":
            body = json.loads(cherrypy.request.body.read())
            patient = self.find_patient_by_id(body.get("chatID"))
            if patient is None:
                raise cherrypy.HTTPError(404, "Patient not found")

            # Same conditions as Data_generator (CONDITION_PROFILES)
            conditions = ["healthy", "tachycardia", "bradycardia", "hypertension", "hypotension",
                          "diabetes", "hyperthyroidism", "hypothyroidism", "renal_failure", "stress_palpitations", "anxiety_palpitations"] 
            condition = body.get("condition")
            if condition is not None and condition not in conditions:
                raise cherrypy.HTTPError(400, f"Unknown condition '{condition}'")

            new_thresholds = {}
            for vital, limits in body.get("thresholds", {}).items():
                if vital not in ("heart_rate", "body_temperature", "blood_pressure_systolic", "blood_pressure_diastolic"):
                    raise cherrypy.HTTPError(400, f"Unknown vital sign '{vital}'")
                try:
                    low, high = float(limits["min"]), float(limits["max"])
                except (KeyError, TypeError, ValueError):
                    raise cherrypy.HTTPError(400, f"Missing or invalid min/max for '{vital}'")
                if low >= high:
                    raise cherrypy.HTTPError(400, f"min must be lower than max for '{vital}'")
                # Whole numbers saved as int
                new_thresholds[vital] = {"min": int(low) if low.is_integer() else low,
                                         "max": int(high) if high.is_integer() else high}

            if condition is not None:
                patient["condition"] = condition
            patient.setdefault("thresholds", {}).update(new_thresholds)
            self.save_database()
            return json.dumps({"condition": patient.get("condition"), "thresholds": patient["thresholds"]})

        elif path[0] == "update_general_info":
            change_body = cherrypy.request.body.read()
            change_body = json.loads(change_body)
            chatID = int(change_body["chatID"])

            if "sensorID" in change_body and self.sensor_in_use(change_body["sensorID"], except_chat_id=chatID):
                raise cherrypy.HTTPError(409, f"Sensor {change_body['sensorID']} is already used by another patient")

            found = False
            for patient in self.data["patients"]:
                if patient["chatID"] == chatID:
                    patient.update(change_body)
                    found = True

            if found:
                with open(self.database_file, "w") as f:
                    json.dump(self.data, f, indent=4)
                return "OK"
            else:
                raise cherrypy.HTTPError(404, "Patient not found")


        elif path[0] == "update_reminder":
            chatID = int(path[1])
            
            change_body = cherrypy.request.body.read()
            change_body = json.loads(change_body)

            target_medicine = change_body.get("medicine_name")  # current medicine name
            new_medicine_name = change_body.get("new_medicine_name")  # new medicine name (optional)
            new_time = change_body.get("new_time")
            
            patient_found = False
            reminder_updated = False
            for patient in self.data["patients"]:
                if patient["chatID"] == chatID:
                    patient_found = True

                    for reminder in patient["reminders"]:
                        if reminder["medicine_name"] == target_medicine:
                            if new_medicine_name:
                                reminder["medicine_name"] = new_medicine_name
                                reminder_updated = True
                            if new_time:
                                reminder["time"] = new_time
                                reminder_updated = True
                            
            if reminder_updated:
                with open(self.database_file, "w") as f:
                    json.dump(self.data, f, indent=4)
                return "OK"
            elif not patient_found:
                raise cherrypy.HTTPError(404, "Patient not found")
            else:
                raise cherrypy.HTTPError(404, "Reminder with that medicine name not found")


        elif path[0] == "update_appointment":
            chatID = int(path[1])

            try:
                change_body = cherrypy.request.body.read()
                change_body = json.loads(change_body)
            except Exception:
                raise cherrypy.HTTPError(400, "Invalid JSON in request body")

            if "target_reason" in change_body:
                target_reason = change_body.get("target_reason")  # target_reason identifies the appointment

                if not target_reason:
                    raise cherrypy.HTTPError(400, "Missing 'target_reason' in request body")

                new_date = change_body.get("new_date")
                new_reason = change_body.get("new_reason")
                new_time = change_body.get("new_time")
                new_status = change_body.get("new_status")
                    
                patient_found = False
                appointment_updated = False
                for patient in self.data["patients"]:
                    if patient["chatID"] == chatID:
                        patient_found = True
            
                        for appointment in patient["appointments"]:
                            if appointment["reason"] == target_reason and appointment["reason"].strip().lower() == target_reason.strip().lower():
                                if new_date:
                                    appointment["date"] = self.normalize_date(new_date)
                                if new_time:
                                    appointment["time"] = new_time
                                if new_reason:
                                    appointment["reason"] = new_reason
                                if new_status:
                                    appointment["status"] = new_status
                                appointment_updated = True
                                        
                if appointment_updated:
                    with open(self.database_file, "w") as f:
                        json.dump(self.data, f, indent=4)
                    return "Database updated"
                elif not patient_found:
                    raise cherrypy.HTTPError(404, "Patient not found")
                else:
                    raise cherrypy.HTTPError(404, "Reminder with that date is not found")


            else:
                patient_found = False
                appointment_updated = False
                for patient in self.data["patients"]:
                    if patient["chatID"] == chatID:
                        patient_found = True
                        for appointment in patient.get("appointments", []):
                            if appointment.get("status") == "pending":
                                appointment["status"] = "confirmed"
                                appointment_updated = True
                                break
                    
                if appointment_updated:
                    self.save_database()
                    return "OK"
                elif not patient_found:
                    raise cherrypy.HTTPError(404, "Patient not found")
                else:
                    raise cherrypy.HTTPError(404, "No pending appointment found for this patient.")


    def DELETE(self, *path, **params):
        if path[0] == "delete_all_reminders":
            chatID = int(params.get("chatID"))
            
            found_patient = False
            for patient in self.data["patients"]:
                if patient["chatID"] == chatID:
                    found_patient = True
                    patient["reminders"] = []
                    break
            
            if found_patient:
                self.save_database()
                return "OK"
            else:
                raise cherrypy.HTTPError(404, "Patient not found")


        elif path[0] == "delete_patient":
            chatID = int(path[1])

            found = False
            for patient in self.data["patients"]:
                if patient["chatID"] == chatID:
                    self.data["patients"].remove(patient)
                    found = True
        
            if found:
                with open(self.database_file, "w") as f:
                    json.dump(self.data, f, indent=4)
                return "OK"
            else:
                raise cherrypy.HTTPError(404, "Patient not found")

        elif path[0] == "delete_reminder":
            chatID = int(path[1])
            target_medicine = params.get("target_medicine")
        
            found_patient = False
            deltete_reminder = False
            for patient in self.data["patients"]:
                if patient["chatID"] == chatID:
                    found_patient = True

                    if len(params) == 0:
                        patient["reminders"] = []
                        deltete_reminder = True 

                    elif len(params) != 0:
                        for reminder in patient["reminders"]:
                            same_name = target_medicine.strip().lower() == reminder["medicine_name"].strip().lower()
                            # optional "time": the same medicine can have several times
                            same_time = not params.get("time") or params["time"].strip() == str(reminder.get("time", "")).strip()
                            if same_name and same_time:
                                patient["reminders"].remove(reminder)
                                deltete_reminder = True
                                break


            if deltete_reminder:
                with open(self.database_file, "w") as f:
                    json.dump(self.data, f, indent=4)
                return "OK"
            elif not found_patient:
                raise cherrypy.HTTPError(404, "Patient not found")
            else:
                raise cherrypy.HTTPError(404, "Reminder with that medicine name not found")


if __name__ == "__main__":
    conf = {
        '/': {
            'request.dispatch': cherrypy.dispatch.MethodDispatcher(),
            'tools.sessions.on': True,
        }
    }

    cherrypy.tree.mount(CatalogService("database.json"), '/', conf)
    cherrypy.config.update({
        'server.socket_host': "0.0.0.0",
        'server.socket_port': 8080
    })
    cherrypy.engine.start()
    cherrypy.engine.block()

