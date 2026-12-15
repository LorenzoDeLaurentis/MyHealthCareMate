import time
import json
import os
import requests

from zoneinfo import ZoneInfo
from MyMQTT import MyMQTT
from datetime import datetime, timedelta

class ReminderManager:
    def __init__(self, broker, port, catalog_url, topics):
        self.broker = broker
        self.port = port
        self.catalog_url = catalog_url
        self.topics = topics
        self.alerted_appointments = set()  # (chatID, date, reason) already reminded
        self.client = MyMQTT("ReminderManager_Service", self.broker, self.port, None)
        
    def start(self):
        self.client.start()
        print("Reminder actived")
        
        while True:
            current_time = datetime.now(ZoneInfo("Europe/Rome")).strftime("%H:%M")
            current_date = datetime.now(ZoneInfo("Europe/Rome")).strftime("%d-%m-%Y")
            
            try:
                # Reminders are read from the catalog:
                patients = requests.get(f"{self.catalog_url}/get_all_patients").json()
                
                print(f"[{current_time}] Checked catalog successfully. Found {len(patients)} patients.", flush=True)

                for patient in patients:
                    reminders = requests.get(f"{self.catalog_url}/get_reminders?chatID={patient['chatID']}").json()
                    for rem in reminders:
                        # Normalized hours: "8:00" == "08:00"
                        try:
                            rem_time = datetime.strptime(str(rem["time"]).strip(), "%H:%M").strftime("%H:%M")
                        except ValueError:
                            continue

                        if rem_time == current_time:
                            topic = self.topics["patient_alert"].replace("+", str(patient['chatID']))
                            payload = {
                                "chatID": patient["chatID"],
                                "msg": f"Reminder for your medicine! \nTake {rem['medicine_name']}!"
                            }
                            self.client.myPublish(topic, payload)
                            print(f"Alert send for {patient['chatID']}")


                    self.check_visit_reminders(patient, current_date)

                    appt_response = requests.get(f"{self.catalog_url}/get_appointments?chatID={patient['chatID']}").json()
                    
                    if not isinstance(appt_response, dict):
                        print(f"Invalid response from catalog for patient {patient['chatID']}: {appt_response!r}")
                        continue
                    
                    appointments = appt_response.get("appointments", [])
                    for appointment in appointments:
                        if not isinstance(appointment, dict):
                            print(f"Skipping invalid appointment entry for patient {patient['chatID']}: {appointment!r}")
                            continue
                        # Only appointments confirmed by the doctor (not pending, rejected or cancelled)
                        if appointment.get("status") != "confirmed":
                            continue
                        appointment_date = appointment.get("date")
                        appointment_time = appointment.get("time")

                        if not appointment_date or str(appointment_date).strip() == "TBD":
                            continue


                        try:
                            appt_dt = datetime.strptime(str(appointment_date).strip(), "%d-%m-%Y")
                            
                        except ValueError:
                            print(f"Invalid appointment date for {patient['chatID']}: {appointment_date}")
                            continue

                        date_key = appt_dt.strftime("%d-%m-%Y")
                        appointment_key = (patient['chatID'], date_key, appointment.get("reason"))
                        # Separate keys for the same-day and 2-days-before reminders, otherwise the same-day one is skipped


                        if date_key == current_date:
                            if (appointment_key, "today") not in self.alerted_appointments:
                                topic = self.topics["patient_alert"].replace("+", str(patient['chatID']))
                                payload = {
                                    "chatID": patient["chatID"],
                                    "msg": f"You have an upcoming appointment TODAY at {appointment_time} with doctor {appt_response.get('doctor')}. Reason: {appointment.get('reason')}"
                                }
                                
                                self.client.myPublish(topic, payload)
                                print(f"You have an upcoming appointment TODAY at {appointment_time} with doctor {appt_response.get('doctor')}. Reason: {appointment.get('reason')}\n")
                                self.alerted_appointments.add((appointment_key, "today"))


                        reminder_date = appt_dt - timedelta(days=2)
                        if reminder_date.strftime("%d-%m-%Y") == current_date:
                            if (appointment_key, "2days") not in self.alerted_appointments:
                                topic = self.topics["patient_alert"].replace("+", str(patient['chatID']))
                                payload = {
                                    "chatID": patient["chatID"],
                                    "msg": f"You have an upcoming appointment in 2 days (on {appointment_date} at {appointment_time}) with doctor {appt_response.get('doctor')}. Reason: {appointment.get('reason')}"
                                }

                                self.client.myPublish(topic,payload)
                                print(f"You have an upcoming appointment in 2 days (on {appointment_date} at {appointment_time}) with doctor {appt_response.get('doctor')}. Reason: {appointment.get('reason')}")
                                self.alerted_appointments.add((appointment_key, "2days"))
                           
            except Exception as e:
                print(f"Error during check: {e}")

            time.sleep(60)

    # Home visits booked by the doctor: reminder 2 days before and on the day
    def check_visit_reminders(self, patient, current_date):
        chatID = patient["chatID"]
        try:
            visits = requests.get(f"{self.catalog_url}/get_visits", params={"chatID": chatID}).json()
        except Exception as e:
            print(f"Could not get visits for {chatID}: {e}")
            return
        if not isinstance(visits, list):
            return

        for visit in visits:
            if not isinstance(visit, dict) or visit.get("status") not in ("scheduled", "accepted"):
                continue
            try:
                visit_dt = datetime.strptime(str(visit.get("date", "")).strip(), "%d-%m-%Y")
            except ValueError:
                continue

            visit_date = visit_dt.strftime("%d-%m-%Y")
            two_days_before = (visit_dt - timedelta(days=2)).strftime("%d-%m-%Y")
            if current_date == visit_date:
                kind, when = "today", "TODAY"
            elif current_date == two_days_before:
                kind, when = "2days", f"in 2 days (on {visit_date})"
            else:
                continue

            # Separate keys, so the same-day reminder is sent after the 2-days-before one
            key = ("visit", chatID, visit.get("visitID"), visit_date, kind)
            if key in self.alerted_appointments:
                continue

            msg = (f"Reminder: you have a home visit {when} at {visit.get('time', 'TBD')} "
                   f"with doctor {visit.get('doctor') or patient.get('doctor', '')}.")
            if visit.get("reason"):
                msg += f" Reason: {visit['reason']}"
            topic = self.topics["patient_alert"].replace("+", str(chatID))
            self.client.myPublish(topic, {"chatID": chatID, "msg": msg})
            print(msg, flush=True)
            self.alerted_appointments.add(key)


def fetch_catalog_config(catalog_url, service_name):
    # Retry: at startup the catalog may not be ready yet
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

    mqtt_config = fetch_catalog_config(catalog_url, "reminder")

    broker = mqtt_config["broker_host"]
    port = mqtt_config["broker_port"]
    topics = mqtt_config["topics"]
    
    print(f"[INFO] Starting ReminderManager with broker={broker}:{port}")
    
    manager = ReminderManager(broker, port, catalog_url, topics)
    manager.start()