import telepot
from telepot.loop import MessageLoop
from telepot.namedtuple import InlineKeyboardMarkup, InlineKeyboardButton
import json
import os
import requests
import time
import threading
from datetime import datetime
from zoneinfo import ZoneInfo
from MyMQTT import MyMQTT

class PatientMonitoringBot:
    def __init__(self, token, catalog_url, broker, port, topics, services=None):
        self.tokenBot = token
        self.catalog_url = catalog_url
        self.topics = topics 
        # Visit topics:
        self.topics.setdefault("visit_booking", "clinician/patient/+/visits/booking")
        self.topics.setdefault("visit_rejection", "clinician/patient/+/visits/rejection")
        self.topics.setdefault("visit_cancellation", "clinician/patient/+/visits/cancellation")
        # REST endpoints from the catalog; SENSOR_URL / DATAPROCESSOR_URL override them outside Docker
        services = services or {}
        self.sensor_url = os.getenv("SENSOR_URL") or services.get("sensor_connector", "http://sensor-connector:5003")
        self.dataprocessor_url = os.getenv("DATAPROCESSOR_URL") or services.get("data_processor", "http://dataprocessor:5002")
        self.bot = telepot.Bot(self.tokenBot)
        
        self.pending_registrations = {}
        # {chatID: index of the appointment being cancelled}
        self.pending_cancellations = {}
        # Sensor alerts muted with "Silence for 2 minutes": {chatID: time.time() until muted}
        self.muted_until = {}
        self.mute_seconds = 120
        # Data Processor anomaly warnings, at most one every 15 minutes: {sensorID: time.time() of the last one}
        self.last_anomaly_notice = {}
        self.anomaly_notice_seconds = 900

        # Text commands -> button callback_data
        self.commands = {
            "/vitals": "vitals",
            "/reminders": "reminders",
            "/prescriptions": "reminders",
            "/appointments": "appointments",
            "/visits": "visits",
            "/stats": "stats",
            "/alerts": "alerts",
            "/profile": "profile"
        }

        self.client = MyMQTT("TelegramBot_03", broker, port, self)
        self.client.start()

        self.client.mySubscribe(self.topics["patient_alert"])
        self.client.mySubscribe(self.topics["appointment_confirmation"])
        self.client.mySubscribe(self.topics["appointment_rejection"])
        self.client.mySubscribe(self.topics["appointment_cancellation"])
        # visits booked/cancelled by the doctor (Node-RED); the rejection is published by the bot
        self.client.mySubscribe(self.topics["visit_booking"])
        self.client.mySubscribe(self.topics["visit_cancellation"])
        self.client.mySubscribe(self.topics["stats"])

        MessageLoop(self.bot, {
            'chat': self.on_chat_message,
            'callback_query': self.on_callback_query
        }).run_as_thread()

    def notify(self, topic, payload):
        try:
            msg_data = json.loads(payload)
            # decode again if it is still a string
            if isinstance(msg_data, str):
                msg_data = json.loads(msg_data)

            if topic.endswith("/stats"):
                self.manage_stats_anomalies(msg_data)
                return

            print(f"MQTT received on {topic}: {msg_data}")

            if "appointments/confirmation" in topic:
                chatID = msg_data.get("chatID")
                date = msg_data.get("date")
                app_time = msg_data.get("time")

                res = requests.get(f"{self.catalog_url}/get_appointments?chatID={chatID}")
                apps = res.json().get("appointments", []) if res.status_code == 200 else []
                pending = next((a for a in apps if isinstance(a, dict) and a.get("status") == "pending"), None)
                if pending is None:
                    print(f"No pending appointment for {chatID}")
                    return

                body = {
                    "target_reason": pending.get("reason"),
                    "new_date": date,
                    "new_time": app_time,
                    "new_status": "confirmed"
                }
                update = requests.put(f"{self.catalog_url}/update_appointment/{chatID}", json=body)
                if update.status_code != 200:
                    print(f"update_appointment failed: {update.status_code} {update.text}")
                    return

                conferma = f"Your doctor confirmed your appointment on {date} at {app_time}."
                self.bot.sendMessage(chatID, conferma)
                self.save_alert(chatID, conferma)
                print(f"Message sent to {chatID}")

            elif "appointments/rejection" in topic:
                chatID = msg_data.get("chatID")
                reason = msg_data.get("reason")
                motivation = msg_data.get("motivation", "")

                body = {"target_reason": reason, "new_status": "rejected"}
                update = requests.put(f"{self.catalog_url}/update_appointment/{chatID}", json=body)
                if update.status_code != 200:
                    print(f"update_appointment failed: {update.status_code} {update.text}")
                    return

                rifiuto = f"Your doctor rejected your appointment request \"{reason}\". Reason: {motivation}"
                self.bot.sendMessage(chatID, rifiuto)
                self.save_alert(chatID, rifiuto)
                print(f"Rejection sent to {chatID}")

            elif "appointments/cancellation" in topic:
                chatID = msg_data.get("chatID")
                reason = msg_data.get("reason")
                cancelled_by = msg_data.get("cancelled_by", "doctor")

                body = {"target_reason": reason, "new_status": "cancelled"}
                update = requests.put(f"{self.catalog_url}/update_appointment/{chatID}", json=body)
                if update.status_code != 200:
                    print(f"update_appointment (cancellation) failed: {update.status_code} {update.text}")
                    return

                reply_text = f"Your appointment \"{reason}\" has been cancelled by your doctor."
                self.bot.sendMessage(chatID, reply_text)
                self.save_alert(chatID, reply_text)
                print(f"Cancellation notification sent to {chatID}")

            # Visit booked by the doctor (Node-RED):
            elif "visits/booking" in topic:
                self.send_visit_booking(msg_data)

            # Visit cancelled by the doctor (Node-RED):
            elif "visits/cancellation" in topic:
                chatID = msg_data.get("chatID")
                reply_text = (f"Your doctor {msg_data.get('doctor', '')} cancelled the home visit "
                         f"on {msg_data.get('date', 'TBD')} at {msg_data.get('time', 'TBD')}.")
                if msg_data.get("reason"):
                    reply_text += f"\nVisit reason: {msg_data['reason']}"
                self.bot.sendMessage(chatID, reply_text)
                self.save_alert(chatID, reply_text)
                print(f"Visit cancellation sent to {chatID}")

            elif "alert" in topic:
                chatID = msg_data.get("chatID")
                reply_text = msg_data.get("msg", "Attenzione: Alert rilevato!")
                if "Reminder for your medicine" in reply_text:
                    self.send_medicine_reminder(chatID, reply_text)
                elif "appointment" in reply_text.lower():
                    self.bot.sendMessage(chatID, reply_text)
                    self.save_alert(chatID, reply_text)
                    print(f"Appointmetn alert sent to {chatID}")
                # Home visit reminder (reminder.py): not a sensor alert, never muted
                elif "home visit" in reply_text.lower():
                    self.bot.sendMessage(chatID, reply_text)
                    self.save_alert(chatID, reply_text)
                    print(f"Visit reminder sent to {chatID}")

                else:
                    # Sensor alerts are not sent while the patient has muted them
                    if time.time() < self.muted_until.get(chatID, 0):
                        print(f"Sensor ALERT muted: {chatID} {reply_text}")
                    else:
                        self.send_sensor_alert(chatID, reply_text)
                        print(f"Sensor ALERT sent: {chatID} {reply_text}")

        except Exception as e:
            print(f"Error processing the MQTT message: {e}")

    def manage_stats_anomalies(self, stats_msg):
        anomalies = stats_msg.get("anomalies")
        sensorID = stats_msg.get("patient_id")
        if not anomalies or not sensorID:
            return
        if time.time() - self.last_anomaly_notice.get(sensorID, 0) < self.anomaly_notice_seconds:
            return

        res = requests.get(f"{self.catalog_url}/patient_by_sensor", params={"sensorID": sensorID}, timeout=5)
        if res.status_code != 200:
            print(f"No patient for sensor {sensorID}: {res.status_code}")
            return
        chatID = res.json().get("chatID")
        # if alerts are muted, the 15-minute window is not used up
        if time.time() < self.muted_until.get(chatID, 0):
            return

        lines = [f"{self.metric_label(a.get('metric'))}: {a.get('value')} ({a.get('severity')})" for a in anomalies]
        self.send_sensor_alert(chatID, "Unusual values detected in your statistics:\n" + "\n".join(lines))
        self.last_anomaly_notice[sensorID] = time.time()

    def metric_label(self, metric):
        labels = {
            "heart_rate": "Heart rate (bpm)",
            "body_temperature": "Temperature (°C)",
            "blood_pressure_systolic": "Systolic pressure (mmHg)",
            "blood_pressure_diastolic": "Diastolic pressure (mmHg)"
        }
        return labels.get(metric, str(metric))

    def format_unified_stats(self, data):
        unified = data.get("unified", {})
        if not unified:
            return None

        minutes = round(data.get("realtime_window_seconds", 0) / 60)
        trend_names = {"unknown": "not available yet"}
        blocks = []
        for metric in ("heart_rate", "body_temperature", "blood_pressure_systolic", "blood_pressure_diastolic"):
            item = unified.get(metric)
            if not item:
                continue
            # real-time values if available, otherwise the last 24 hours
            values = item.get("realtime") or item.get("longterm") or {}
            trend = item.get("trend_direction", "unknown")
            blocks.append(f"{self.metric_label(metric)}\n"
                          f"Mean {values.get('mean', 0):.1f} | Min {values.get('min', 0):.1f} | Max {values.get('max', 0):.1f}\n"
                          f"Trend: {trend_names.get(trend, trend)}")
        if not blocks:
            return None
        return f"Your statistics (last {minutes} minutes, trend of the last 24 hours):\n\n" + "\n\n".join(blocks)

    def save_alert(self, chatID, message):
        user = requests.get(f"{self.catalog_url}/search_patient?chatID={chatID}").json()
        alerts = user.get("alerts", [])
        alerts.append({
            "message": message,
            "timestamp": datetime.now(ZoneInfo("Europe/Rome")).strftime("%H:%M:%S")
        })
        res = requests.put(f"{self.catalog_url}/update_general_info", json={"chatID": chatID, "alerts": alerts})
        if res.status_code != 200:
            print(f"Saving the alert failed: {res.status_code} {res.text}")

    def send_medicine_reminder(self, chatID, reply_text):
        buttons = [[InlineKeyboardButton(text="Taken", callback_data='med_taken'),
                    InlineKeyboardButton(text="Not taken", callback_data='med_not_taken'),
                    InlineKeyboardButton(text="Passed", callback_data='med_passed')]]
        self.bot.sendMessage(chatID, f"ALERT: {reply_text}", reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))

    # Taken/Passed close the reminder, Not taken sends it again after 5 minutes
    def manage_medicine_answer(self, chatID, message, answer):
        try:
            self.bot.editMessageReplyMarkup((chatID, message['message_id']), reply_markup=None)
        except Exception as e:
            print(f"[reminder] {type(e).__name__}: {e}")

        if answer == 'med_not_taken':
            reply_text = message.get('text', '').replace("ALERT: ", "", 1)
            threading.Timer(300, self.send_medicine_reminder, args=(chatID, reply_text)).start()
            self.bot.sendMessage(chatID, "The reminder will be resent in 5 minutes")

        self.send_menu_button(chatID)

    def send_sensor_alert(self, chatID, reply_text):
        buttons = [[InlineKeyboardButton(text="Silence for 2 minutes", callback_data='mute_alerts')]]
        self.bot.sendMessage(chatID, f"ALERT: {reply_text}", reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))

    def mute_alerts(self, chatID, message):
        self.muted_until[chatID] = time.time() + self.mute_seconds
        try:
            self.bot.editMessageReplyMarkup((chatID, message['message_id']), reply_markup=None)
        except Exception as e:
            print(f"[mute_alerts] {type(e).__name__}: {e}")
        self.bot.sendMessage(chatID, "Alerts silenced for 2 minutes.")

    def on_chat_message(self, msg):
        content_type, chat_type, chatID = telepot.glance(msg)
        message_text = msg.get('text', '')

        if chatID in self.pending_registrations:
            self.manage_registration(chatID, message_text)
            return

        if message_text == '/start':
            try:
                response = requests.get(f"{self.catalog_url}/search_patient?chatID={chatID}")
                if response.status_code == 200:
                    user_data = response.json()
                    self.bot.sendMessage(chatID, f"Welcome {user_data.get('name', '')}")
                    self.send_main_menu(chatID)
                else:
                    self.bot.sendMessage(chatID, "Welcome! You are not registered. Let's get started.\nWhat's your name? (name and surname)")
                    self.pending_registrations[chatID] = {"step": 1}
            except Exception as e:
                print(f"[/start] {type(e).__name__}: {e}")
                self.bot.sendMessage(chatID, f"Error connecting to the catalog ({type(e).__name__}).")

        elif message_text in self.commands:
            self.manage_action(chatID, self.commands[message_text])

    def sensors_used_by_others(self, chatID):
        # sensorIDs (lowercase) of every other patient in the catalog
        res = requests.get(f"{self.catalog_url}/get_all_patients", timeout=5)
        res.raise_for_status()
        return {str(p.get("sensorID") or "").strip().lower()
                for p in res.json()
                if str(p.get("chatID")) != str(chatID) and p.get("sensorID")}

    def first_free_sensor(self, used):
        n = 1
        while f"sensor{n:02d}" in used:
            n += 1
        return f"sensor{n:02d}"

    def sensor_taken_message(self, sensor_id, used):
        free = self.first_free_sensor(used)
        if not sensor_id:
            return f"Write the name of your sensor (e.g. {free}):"
        return (f"Sensor {sensor_id} is already used by another patient.\n"
                f"Write another sensor name (e.g. {free}):")

    def manage_registration(self, chatID, text):
        state = self.pending_registrations[chatID]
        if state["step"] == 1:
            state["fullname"] = text
            self.bot.sendMessage(chatID, "What is your date of birth? (DD-MM-YYYY)")
            state["step"] = 2
        elif state["step"] == 2:
            state["birthdate"] = text
            self.bot.sendMessage(chatID, "What is your doctor name? (name and surname)")
            state["step"] = 3
        elif state["step"] == 3:
            
            try:
                doctors = requests.get(f"{self.catalog_url}/get_doctors").json()
            except Exception as e:
                print(f"[get_doctors] {type(e).__name__}: {e}")
                self.bot.sendMessage(chatID, f"Error connecting to the catalog ({type(e).__name__}). Write your doctor name again:")
                return
            doctor = next((d for d in doctors if d["name"].strip().lower() == text.strip().lower()), None)
            if doctor is None:
                names = ", ".join(d["name"] for d in doctors)
                self.bot.sendMessage(chatID, f"Doctor not found. Available doctors: {names}\nWhat is your doctor name? (name and surname)")
                return
            state["doctor"] = doctor["name"]
            try:
                example = self.first_free_sensor(self.sensors_used_by_others(chatID))
            except Exception as e:
                print(f"[sensor check] {type(e).__name__}: {e}")
                example = "sensor10"
            self.bot.sendMessage(chatID, f"Name of your biomedical sensor (e.g. {example}):")
            state["step"] = 4
        elif state["step"] == 4:
            sensor_id = text.strip().lower()
            # One sensor per patient: if it is taken, ask again (the catalog also refuses it with 409)
            try:
                used = self.sensors_used_by_others(chatID)
            except Exception as e:
                print(f"[sensor check] {type(e).__name__}: {e}")
                self.bot.sendMessage(chatID, f"Error connecting to the catalog ({type(e).__name__}). Write the sensor name again:")
                return
            if not sensor_id or sensor_id in used:
                self.bot.sendMessage(chatID, self.sensor_taken_message(sensor_id, used))
                return
            state["sensor_id"] = sensor_id
            new_user = {
                "chatID": chatID,
                "name": state["fullname"],
                "birthdate": state["birthdate"],
                "doctor": state["doctor"],
                "sensorID": state["sensor_id"]
            }
            try:
                check_res = requests.get(f"{self.catalog_url}/search_patient?chatID={chatID}")

                if check_res.status_code == 200:
                    res = requests.put(f"{self.catalog_url}/update_general_info", json=new_user)
                    ok_msg = "Profile updated successfully!"
                else:
                    res = requests.post(f"{self.catalog_url}/add_patient", json=new_user)
                    ok_msg = f"Welcome, {state['fullname']}! Registration complete."

                if res.status_code == 200:
                    self.bot.sendMessage(chatID, ok_msg)
                elif res.status_code == 409:
                    # taken by another patient in the meantime: stay on this step
                    self.bot.sendMessage(chatID, self.sensor_taken_message(sensor_id, self.sensors_used_by_others(chatID)))
                    return
                else:
                    print(f"Registration failed: {res.status_code} {res.text}")
                    self.bot.sendMessage(chatID, "Error saving profile. Try again.")
            except Exception as e:
                print(f"[registration] {type(e).__name__}: {e}")
                self.bot.sendMessage(chatID, f"Error connecting to the catalog ({type(e).__name__}).")
            
            del self.pending_registrations[chatID]
            self.send_main_menu(chatID)

        elif state.get("step") == "waiting_app_reason":
            reason = text
            # Clear the state first: if something fails, the next message is not taken as a reason again
            del self.pending_registrations[chatID]

            try:
                name = requests.get(f"{self.catalog_url}/search_patient?chatID={chatID}").json().get("name", "Unknown")
                mqtt_payload = {
                    "patient_name": name,
                    "chatID": chatID,
                    "reason": reason,
                    "status": "pending"
                }
                self.client.myPublish(self.topics["appointment_request"], mqtt_payload)
                catalog_body = {**mqtt_payload, "date": "TBD", "time": "TBD"}
                res = requests.post(f"{self.catalog_url}/add_appointment", json=catalog_body)
                print(mqtt_payload)
                if res.status_code == 200:
                    self.bot.sendMessage(chatID, "Appointment saved. We requested to your doctor an appointment.")
                else:
                    print(f"add_appointment failed: {res.status_code} {res.text}")
                    self.bot.sendMessage(chatID, "Error saving appointment. Try again.")
            except Exception as e:
                self.bot.sendMessage(chatID, f"Error: {e}")
           
            self.send_main_menu(chatID)

        elif state.get("step") == "waiting_rem_data":
            parts = [p.strip() for p in text.split(",")]
            # The time can be written before or after the medicine
            times = [p for p in parts if self.normalize_time(p)]
            meds = [p for p in parts if not self.normalize_time(p)]
            if len(parts) != 2 or len(times) != 1 or len(meds) != 1:
                self.bot.sendMessage(chatID, "Format error. Try again ('Aspirin, 08:30' or '08:30, Aspirin'):")
                return

            del self.pending_registrations[chatID]
            # Time always HH:MM (8:00 -> 08:00)
            payload = {"chatID": chatID, "medicine_name": meds[0], "time": self.normalize_time(times[0])}
            try:
                res = requests.post(f"{self.catalog_url}/add_reminder", json=payload)
                if res.status_code == 200:
                    self.bot.sendMessage(chatID, "Prescription saved!")
                else:
                    print(f"add_reminder failed: {res.status_code} {res.text}")
                    self.bot.sendMessage(chatID, "Error saving prescription. Try again.")
            except Exception as e:
                print(f"[add_reminder] {type(e).__name__}: {e}")
                self.bot.sendMessage(chatID, f"Error connecting to the catalog ({type(e).__name__}).")
            self.send_main_menu(chatID)

    def _get_cancellable_appointments(self, chatID):
        res = requests.get(f"{self.catalog_url}/get_appointments?chatID={chatID}")
        if res.status_code != 200:
            return []
        all_apps = res.json().get("appointments", [])
        return [
            a for a in all_apps
            if isinstance(a, dict)
            and not self.is_past_appointment(a)
            and a.get("status") not in ("rejected", "cancelled")
        ]

    def show_appointments_for_cancellation(self, chatID):
        apps = self._get_cancellable_appointments(chatID)
        if not apps:
            self.bot.sendMessage(chatID, "You have no appointments that can be cancelled.")
            self.send_menu_button(chatID)
            return

        buttons = []
        for i, a in enumerate(apps):
            label = (
                f"{a.get('date','TBD')} {a.get('time','TBD')} "
                f"– {a.get('reason','')} ({a.get('status','')})"
            )
            buttons.append([InlineKeyboardButton(text=label, callback_data=f"app_cancel_{i}")])

        buttons.append([InlineKeyboardButton(text="Back", callback_data="main_menu")])
        self.bot.sendMessage(
            chatID,
            "Tap the appointment you want to cancel:",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons)
        )

    def cancel_appointment(self, chatID, index: int):
        """Cancel the appointment at `index` in the cancellable list: update the catalog, notify the doctor over MQTT, confirm to the patient."""
        apps = self._get_cancellable_appointments(chatID)

        if index < 0 or index >= len(apps):
            self.bot.sendMessage(chatID, "Appointment not found. It may have already been cancelled.")
            self.send_menu_button(chatID)
            return

        appointment = apps[index]
        reason = appointment.get("reason", "Unknown")
        date   = appointment.get("date", "TBD")
        time_  = appointment.get("time", "TBD")

        try:
            body = {"target_reason": reason, "new_status": "cancelled"}
            res = requests.put(f"{self.catalog_url}/update_appointment/{chatID}", json=body)
            if res.status_code != 200:
                self.bot.sendMessage(chatID, "Could not cancel the appointment. Please try again.")
                print(f"cancel_appointment catalog update failed: {res.status_code} {res.text}")
                self.send_menu_button(chatID)
                return
        except Exception as e:
            self.bot.sendMessage(chatID, f"Connection error: {e}")
            self.send_menu_button(chatID)
            return

        try:
            patient_name = requests.get(
                f"{self.catalog_url}/search_patient?chatID={chatID}"
            ).json().get("name", "Unknown")

            mqtt_payload = {
                "chatID":        chatID,
                "patient_name":  patient_name,
                "reason":        reason,
                "date":          date,
                "time":          time_,
                "cancelled_by":  "patient",
            }
            self.client.myPublish(self.topics["appointment_cancelled"], mqtt_payload)
            print(f"Cancellation MQTT published for patient {chatID}: {reason}")
        except Exception as e:
            # MQTT failure is non-fatal: the catalog is already updated
            print(f"[cancel_appointment] MQTT publish failed: {e}")

        confirmation = f"Appointment \"{reason}\" on {date} at {time_} has been cancelled."
        self.bot.sendMessage(chatID, f"{confirmation}")
        self.save_alert(chatID, confirmation)
        self.send_menu_button(chatID)

    # Home visits are booked by the doctor from Node-RED.
    # States: scheduled -> accepted / rejected (patient); scheduled / accepted -> cancelled (doctor)

    def send_visit_booking(self, data):
        chatID = data.get("chatID")
        visitID = data.get("visitID")
        reply_text = (f"Your doctor {data.get('doctor', '')} booked a home visit for you.\n\n"
                 f"Date:   {data.get('date', 'TBD')}\n"
                 f"Time:   {data.get('time', 'TBD')}\n"
                 f"Doctor: {data.get('doctor', '')}")
        if data.get("reason"):
            reply_text += f"\nReason: {data['reason']}"
        reply_text += "\n\nIf you are not available that day, press Reject."
        buttons = [[InlineKeyboardButton(text="Accept", callback_data=f"visit_accept_{visitID}"),
                    InlineKeyboardButton(text="Reject", callback_data=f"visit_reject_{visitID}")]]
        self.bot.sendMessage(chatID, reply_text, reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))
        self.save_alert(chatID, f"Home visit booked on {data.get('date', 'TBD')} at {data.get('time', 'TBD')} with doctor {data.get('doctor', '')}.")
        print(f"Visit booking sent to {chatID}: {visitID}")

    def _get_visits(self, chatID):
        res = requests.get(f"{self.catalog_url}/get_visits", params={"chatID": chatID})
        return res.json() if res.status_code == 200 else []

    def _find_visit(self, chatID, visitID):
        return next((v for v in self._get_visits(chatID) if v.get("visitID") == visitID), None)

    def _get_open_visits(self, chatID):
        return [v for v in self._get_visits(chatID)
                if v.get("status") in ("scheduled", "accepted") and not self.is_past_appointment(v)]

    def show_visits(self, chatID):
        visits = self._get_open_visits(chatID)
        if not visits:
            self.bot.sendMessage(chatID, "You have no upcoming home visits.",
                                 reply_markup=InlineKeyboardMarkup(inline_keyboard=[self.main_menu_row()]))
            return
        lines = [f"{v.get('date', 'TBD')} {v.get('time', 'TBD')} - {v.get('reason', '')} ({v.get('status', '')})" for v in visits]
        buttons = [[InlineKeyboardButton(text=f"Reject {v.get('date', 'TBD')} {v.get('time', '')}",
                                         callback_data=f"visit_reject_{v.get('visitID')}")] for v in visits]
        buttons.append(self.main_menu_row())
        self.bot.sendMessage(chatID, "Your upcoming home visits:\n" + "\n".join(lines),
                             reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))

    def manage_visit_answer(self, chatID, message, query_data):
        try:
            self.bot.editMessageReplyMarkup((chatID, message['message_id']), reply_markup=None)
        except Exception as e:
            print(f"[visit] {type(e).__name__}: {e}")

        if query_data == "visit_keep":
            self.bot.sendMessage(chatID, "OK, the visit is kept.")
            self.send_menu_button(chatID)
            return

        if query_data.startswith("visit_reject_confirm_"):
            action, visitID = "rejected", query_data[len("visit_reject_confirm_"):]
        elif query_data.startswith("visit_reject_"):
            action, visitID = "ask_reject", query_data[len("visit_reject_"):]
        elif query_data.startswith("visit_accept_"):
            action, visitID = "accepted", query_data[len("visit_accept_"):]
        else:
            return

        try:
            visit = self._find_visit(chatID, visitID)
        except Exception as e:
            self.bot.sendMessage(chatID, f"Connection error: {e}")
            self.send_menu_button(chatID)
            return
        if visit is None or visit.get("status") not in ("scheduled", "accepted"):
            stato = visit.get("status") if visit else "not found"
            self.bot.sendMessage(chatID, f"This visit can no longer be changed ({stato}).")
            self.send_menu_button(chatID)
            return

        visit_when = f"{visit.get('date', 'TBD')} at {visit.get('time', 'TBD')}"

        if action == "ask_reject":
            buttons = [[InlineKeyboardButton(text="Yes, reject it", callback_data=f"visit_reject_confirm_{visitID}"),
                        InlineKeyboardButton(text="No, keep it", callback_data="visit_keep")]]
            self.bot.sendMessage(chatID, f"Are you sure you are not available for the home visit on {visit_when}?\n"
                                         f"Your doctor will be notified.",
                                 reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))
            return

        body = {"chatID": chatID, "visitID": visitID, "status": action, "by": "patient"}
        if action == "rejected":
            body["motivation"] = "Patient not available on that day"
        try:
            res = requests.put(f"{self.catalog_url}/update_visit_status", json=body)
        except Exception as e:
            self.bot.sendMessage(chatID, f"Connection error: {e}")
            self.send_menu_button(chatID)
            return
        if res.status_code != 200:
            print(f"update_visit_status failed: {res.status_code} {res.text}")
            self.bot.sendMessage(chatID, "Could not update the visit. Please try again.")
            self.send_menu_button(chatID)
            return

        if action == "accepted":
            reply_text = f"You accepted the home visit on {visit_when}."
        else:
            try:
                patient_name = requests.get(f"{self.catalog_url}/search_patient?chatID={chatID}").json().get("name", "Unknown")
                mqtt_payload = {
                    "chatID": chatID,
                    "patient_name": patient_name,
                    "visitID": visitID,
                    "date": visit.get("date", "TBD"),
                    "time": visit.get("time", "TBD"),
                    "reason": visit.get("reason", ""),
                    "doctor": visit.get("doctor", ""),
                    "status": "rejected",
                    "motivation": body["motivation"]
                }
                self.client.myPublish(self.topics["visit_rejection"].replace("+", str(chatID)), mqtt_payload)
            except Exception as e:
                print(f"[visit rejection] MQTT publish failed: {e}")
            reply_text = f"You rejected the home visit on {visit_when}. Your doctor has been notified."

        self.bot.sendMessage(chatID, reply_text)
        self.save_alert(chatID, reply_text)
        self.send_menu_button(chatID)

    def _get_reminders(self, chatID):
        res = requests.get(f"{self.catalog_url}/get_reminders?chatID={chatID}")
        return res.json() if res.status_code == 200 else []

    def show_reminders_for_deletion(self, chatID):
        reminders = self._get_reminders(chatID)
        if not reminders:
            self.bot.sendMessage(chatID, "You have no prescriptions to delete.")
            self.send_menu_button(chatID)
            return

        buttons = []
        for i, r in enumerate(reminders):
            label = f"{r.get('medicine_name', '')} at {r.get('time', '')}"
            buttons.append([InlineKeyboardButton(text=label, callback_data=f"rem_delete_{i}")])
        buttons.append([InlineKeyboardButton(text="Back", callback_data="main_menu")])
        self.bot.sendMessage(chatID, "Tap the prescription you want to delete:",
                             reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))

    # Delete only the chosen reminder (the same medicine may have several times):
    # the list without it is sent back to the catalog (PUT update_general_info)
    def delete_reminder(self, chatID, index: int):
        reminders = self._get_reminders(chatID)
        if index < 0 or index >= len(reminders):
            self.bot.sendMessage(chatID, "Prescription not found. It may have already been deleted.")
            self.send_menu_button(chatID)
            return

        removed = reminders.pop(index)
        try:
            res = requests.put(f"{self.catalog_url}/update_general_info",
                               json={"chatID": chatID, "reminders": reminders})
            if res.status_code != 200:
                print(f"delete_reminder failed: {res.status_code} {res.text}")
                self.bot.sendMessage(chatID, "Could not delete the prescription. Please try again.")
                self.send_menu_button(chatID)
                return
        except Exception as e:
            self.bot.sendMessage(chatID, f"Connection error: {e}")
            self.send_menu_button(chatID)
            return

        self.bot.sendMessage(chatID, f"Prescription \"{removed.get('medicine_name', '')}\" at {removed.get('time', '')} has been deleted.")
        self.send_menu_button(chatID)

    def main_menu_row(self):
        return [InlineKeyboardButton(text="Main menu", callback_data='main_menu')]

    def send_menu_button(self, chatID):
        buttons = [self.main_menu_row()]
        self.bot.sendMessage(chatID, "Menu:", reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))

    def send_main_menu(self, chatID):
        buttons = [
            [InlineKeyboardButton(text="Vitals", callback_data='vitals'),
             InlineKeyboardButton(text="Prescriptions", callback_data='reminders')],
            [InlineKeyboardButton(text="Appointments", callback_data='appointments'),
             InlineKeyboardButton(text="Stats", callback_data='stats')],
            [InlineKeyboardButton(text="Alerts", callback_data='alerts'),
             InlineKeyboardButton(text="Profile", callback_data='profile')],
            [InlineKeyboardButton(text="Home visits", callback_data='visits')]
        ]
        keyboard = InlineKeyboardMarkup(inline_keyboard=buttons)
        self.bot.sendMessage(chatID, text=f"What do you need to do?\n(In the menu you can see what each button do) ", reply_markup=keyboard)

    def normalize_time(self, text):
        try:
            return datetime.strptime(text.strip(), "%H:%M").strftime("%H:%M")
        except ValueError:
            return None

    # True if the date is before today (TBD or unknown formats stay visible)
    def is_past_appointment(self, a):
        date = a.get("date") if isinstance(a, dict) else a
        for fmt in ("%d-%m-%Y", "%Y-%m-%d", "%d/%m/%Y"):
            try:
                return datetime.strptime(str(date), fmt).date() < datetime.now().date()
            except ValueError:
                pass
        return False

    def on_callback_query(self, msg):
        query_id, chatID, query_data = telepot.glance(msg, flavor='callback_query')
        # acknowledge the click to Telegram, so the button does not stay highlighted
        self.bot.answerCallbackQuery(query_id)

        if query_data in ('med_taken', 'med_not_taken', 'med_passed'):
            self.manage_medicine_answer(chatID, msg['message'], query_data)
            return

        if query_data == 'mute_alerts':
            self.mute_alerts(chatID, msg['message'])
            return

        if query_data.startswith('visit_'):
            self.manage_visit_answer(chatID, msg['message'], query_data)
            return

        self.manage_action(chatID, query_data)

    def manage_action(self, chatID, query_data):
        # Unregistered patients get a 404 from the catalog: ask them to register instead of failing
        try:
            check = requests.get(f"{self.catalog_url}/search_patient?chatID={chatID}")
        except Exception as e:
            print(f"[manage_action] {type(e).__name__}: {e}")
            self.bot.sendMessage(chatID, f"Error connecting to the catalog ({type(e).__name__}).")
            return
        if check.status_code != 200:
            self.bot.sendMessage(chatID, "You are not registered yet. Send /start to register.")
            return

        if query_data == 'vitals':
            keyboard = InlineKeyboardMarkup(inline_keyboard=[self.main_menu_row()])
            try:
                user = requests.get(f"{self.catalog_url}/search_patient?chatID={chatID}").json()
                sensorID = user.get("sensorID")
                res = requests.get(f"{self.sensor_url}/sensors/{sensorID}/latest")

                if res.status_code == 200:
                    data = res.json()
                    msg = (f"Latest vital signs:\n\n"
                            f"Heart rate: {data['heart_rate']} bpm\n"
                            f"Temperature: {data['body_temperature']} °C\n"
                            f"Blood pressure: {data['blood_pressure_systolic']}/{data['blood_pressure_diastolic']} mmHg")
                    self.bot.sendMessage(chatID, msg, parse_mode='Markdown', reply_markup=keyboard)
                else:
                    self.bot.sendMessage(chatID, "Data not available at the moment.", reply_markup=keyboard)
            except Exception as e:
                self.bot.sendMessage(chatID, f"Connection error: {e}", reply_markup=keyboard)

        elif query_data == 'appointments':
            res = requests.get(f"{self.catalog_url}/get_appointments?chatID={chatID}")
            data = res.json()
            doctor = data.get("doctor")
            # hide appointments before today and requests rejected by the doctor
            appointments = [a for a in data.get("appointments", [])
                            if not self.is_past_appointment(a) and not (isinstance(a, dict) and a.get("status") == "rejected")]
            
            if not appointments:
                text = f"No appointments found with doctor {doctor}."
            else:
                lines = []
                for a in appointments:
                    if isinstance(a, dict):
                        lines.append(f"{a.get('date', 'TBD')} {a.get('time', 'TBD')} - {a.get('reason', '')} ({a.get('status', '')})")
                    else:
                        lines.append(f"Appointment on {a}")
                text = f"Your appointments with doctor {doctor}:\n" + "\n".join(lines)
            
            buttons = [
                    [InlineKeyboardButton(text="Book new",    callback_data='app_create'),
                     InlineKeyboardButton(text="Cancel one",  callback_data='app_cancel_select')],
                    [InlineKeyboardButton(text="Delete all",  callback_data='app_delete'),
                     InlineKeyboardButton(text="Main menu",   callback_data='main_menu')]]
            self.bot.sendMessage(chatID, text, reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))
        elif query_data == 'app_create':
            self.bot.sendMessage(chatID, "What is the reason for the appointment?")
            self.pending_registrations[chatID] = {"step": "waiting_app_reason"}
        elif query_data == 'app_delete':
            try:
                res = requests.put(f"{self.catalog_url}/update_general_info",
                                   json={"chatID": chatID, "appointments": []})
                if res.status_code == 200:
                    self.bot.sendMessage(chatID, "All appointments have been deleted!")
                else:
                    self.bot.sendMessage(chatID, "Try again.")
            except Exception as e:
                self.bot.sendMessage(chatID, f"Connection error: {e}")
            self.send_menu_button(chatID)

        elif query_data == 'app_cancel_select':
            self.show_appointments_for_cancellation(chatID)

        elif query_data.startswith('app_cancel_') and not query_data.startswith('app_cancel_confirm_'):
            try:
                index = int(query_data.split('app_cancel_')[1])
            except (IndexError, ValueError):
                self.bot.sendMessage(chatID, "Invalid selection. Please try again.")
                self.send_menu_button(chatID)
                return

            apps = self._get_cancellable_appointments(chatID)
            if index < 0 or index >= len(apps):
                self.bot.sendMessage(chatID, "Appointment not found.")
                self.send_menu_button(chatID)
                return

            a = apps[index]
            confirm_text = (
                f"Are you sure you want to cancel this appointment?\n\n"
                f"Date:   {a.get('date', 'TBD')}\n"
                f"Time:   {a.get('time', 'TBD')}\n"
                f"Reason: {a.get('reason', '')}\n"
                f"Status: {a.get('status', '')}"
            )
            buttons = [
                [InlineKeyboardButton(text="Yes, cancel it",  callback_data=f"app_cancel_confirm_{index}"),
                 InlineKeyboardButton(text="No, go back",     callback_data="app_cancel_select")]
            ]
            self.bot.sendMessage(chatID, confirm_text,
                                 reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))

        elif query_data.startswith('app_cancel_confirm_'):
            try:
                index = int(query_data.split('app_cancel_confirm_')[1])
            except (IndexError, ValueError):
                self.bot.sendMessage(chatID, "Invalid selection. Please try again.")
                self.send_menu_button(chatID)
                return
            self.cancel_appointment(chatID, index)  
            
        elif query_data == 'visits':
            try:
                self.show_visits(chatID)
            except Exception as e:
                self.bot.sendMessage(chatID, f"Connection error: {e}")
                self.send_menu_button(chatID)

        elif query_data == "reminders":
            res = requests.get(f"{self.catalog_url}/get_reminders?chatID={chatID}")
            reminders = res.json()
            
            if not reminders:
                text = "No prescriptions found."
            else:
                text = "Your prescriptions:\n" + "\n".join([f"{r['medicine_name']} at {r['time']}" for r in reminders])
            
            buttons = [[InlineKeyboardButton(text="Create", callback_data='rem_create'),
                        InlineKeyboardButton(text="Delete one", callback_data='rem_delete_select')],
                       [InlineKeyboardButton(text="Delete all", callback_data='rem_delate'),
                        InlineKeyboardButton(text="Main menu", callback_data='main_menu')]]
            self.bot.sendMessage(chatID, text, reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))

        elif query_data == 'rem_delete_select':
            self.show_reminders_for_deletion(chatID)

        elif query_data.startswith('rem_delete_') and not query_data.startswith('rem_delete_confirm_'):
            try:
                index = int(query_data.split('rem_delete_')[1])
            except (IndexError, ValueError):
                self.bot.sendMessage(chatID, "Invalid selection. Please try again.")
                self.send_menu_button(chatID)
                return

            reminders = self._get_reminders(chatID)
            if index < 0 or index >= len(reminders):
                self.bot.sendMessage(chatID, "Prescription not found.")
                self.send_menu_button(chatID)
                return

            r = reminders[index]
            confirm_text = (
                f"Are you sure you want to delete this prescription?\n\n"
                f"Medicine: {r.get('medicine_name', '')}\n"
                f"Time:     {r.get('time', '')}"
            )
            buttons = [
                [InlineKeyboardButton(text="Yes, delete it", callback_data=f"rem_delete_confirm_{index}"),
                 InlineKeyboardButton(text="No, go back", callback_data="rem_delete_select")]
            ]
            self.bot.sendMessage(chatID, confirm_text, reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))

        elif query_data.startswith('rem_delete_confirm_'):
            try:
                index = int(query_data.split('rem_delete_confirm_')[1])
            except (IndexError, ValueError):
                self.bot.sendMessage(chatID, "Invalid selection. Please try again.")
                self.send_menu_button(chatID)
                return
            self.delete_reminder(chatID, index)
        elif query_data == "rem_create":
            self.bot.sendMessage(chatID, "Enter: medicine_name, HH:MM (example: Aspirin, 08:30)")
            self.pending_registrations[chatID] = {"step": "waiting_rem_data"}            
        elif query_data == "rem_delate":
            url = f"{self.catalog_url}/delete_all_reminders?chatID={chatID}"
            try:
                res = requests.delete(url)
                if res.status_code == 200:
                    self.bot.sendMessage(chatID, "All prescriptions have been deleted!")
                else:
                    self.bot.sendMessage(chatID, "Try again.")
            except Exception as e:
                self.bot.sendMessage(chatID, f"Connection error: {e}")
            self.send_menu_button(chatID)
        
        elif query_data == 'stats':
            buttons = [self.main_menu_row()]
            try:
                user = requests.get(f"{self.catalog_url}/search_patient?chatID={chatID}").json()
                sensorID = user.get("sensorID")
                res = requests.get(f"{self.dataprocessor_url}/patients/{sensorID}/unified-stats",
                                   params={"period": "daily"}, timeout=10)
                text = self.format_unified_stats(res.json()) if res.status_code == 200 else None
                if text is None:
                    text = "Statistics are not available at the moment."

                channel_id = (user.get("thingspeak") or {}).get("channel_id")
                if channel_id:
                    buttons.insert(0, [InlineKeyboardButton(
                        text="Open ThingSpeak chart", url=f"https://thingspeak.com/channels/{channel_id}")])
                self.bot.sendMessage(chatID, text, reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))
            except Exception as e:
                self.bot.sendMessage(chatID, f"Connection error: {e}",
                                     reply_markup=InlineKeyboardMarkup(inline_keyboard=[self.main_menu_row()]))
        
        elif query_data == 'alerts':
            res = requests.get(f"{self.catalog_url}/search_patient?chatID={chatID}")
            alerts = res.json().get("alerts", []) if res.status_code == 200 else []
            
            if not alerts:
                text = "No alerts found."
            else:
                # only the time, also for alerts saved earlier as "DD-MM-YYYY HH:MM"
                text = "Your alerts:\n" + "\n".join([f"{a['message']} at {str(a['timestamp']).split()[-1]}" for a in alerts])
            
            buttons = [[InlineKeyboardButton(text="Main menu", callback_data='main_menu'),
                        InlineKeyboardButton(text="Delete alerts", callback_data='alerts_delete')]]
            self.bot.sendMessage(chatID, text, reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))

        elif query_data == 'alerts_delete':
            try:
                res = requests.put(f"{self.catalog_url}/update_general_info",
                                   json={"chatID": chatID, "alerts": []})
                if res.status_code == 200:
                    self.bot.sendMessage(chatID, "All saved alerts have been deleted!")
                else:
                    print(f"alerts_delete failed: {res.status_code} {res.text}")
                    self.bot.sendMessage(chatID, "Could not delete the alerts. Please try again.")
            except Exception as e:
                self.bot.sendMessage(chatID, f"Connection error: {e}")
            self.send_menu_button(chatID)


        elif query_data == 'profile':
            self.bot.sendMessage(chatID, "Here is your data registered in the system:")
            try:
                res = requests.get(f"{self.catalog_url}/search_patient?chatID={chatID}")
                if res.status_code == 200:
                    user = res.json()
                    msg = (f"Name: {user['name']}\n"
                           f"Birthdate: {user['birthdate']}\n"
                           f"Doctor: {user['doctor']}\n"
                           f"Sensor ID: {user['sensorID']}")
                    
                    buttons = [
                        [InlineKeyboardButton(text="Edit profile", callback_data='edit_profile')],
                        [InlineKeyboardButton(text="Main menu", callback_data='main_menu')]]
                    
                    keyboard = InlineKeyboardMarkup(inline_keyboard=buttons)
                    self.bot.sendMessage(chatID, msg, reply_markup=keyboard)
                else:
                    self.bot.sendMessage(chatID, "Profile not found. Please register again.")
                    self.send_menu_button(chatID)
            except Exception as e:
                self.bot.sendMessage(chatID, f"Connection error: {e}")
                self.send_menu_button(chatID)
        elif query_data == 'edit_profile':
            self.bot.sendMessage(chatID, "Let's update your profile. What's your name? (name and surname)")
            self.pending_registrations[chatID] = {"step": 1}
        elif query_data == 'main_menu':
            self.send_main_menu(chatID)


# MQTT config and REST endpoints from the catalog
def fetch_catalog_config(catalog_url, attempts=10, delay=3):
    for attempt in range(1, attempts + 1):
        try:
            res = requests.get(f"{catalog_url}/config", params={"service": "telegram_bot"}, timeout=5)
            res.raise_for_status()
            cfg = res.json()
            cfg["mqtt"]  # KeyError (retry) if the MQTT section is missing
            return cfg
        except (requests.RequestException, KeyError, ValueError) as e:
            print(f"[config] attempt {attempt}/{attempts} failed: {type(e).__name__}: {e}")
            time.sleep(delay)
    raise RuntimeError("Could not read the configuration from the catalog")


if __name__ == "__main__":
    config = json.load(open("conf.json"))

    # Docker: conf.json (http://catalog:8080). Outside Docker: CATALOG_URL=http://127.0.0.1:8080
    catalog_url = os.getenv("CATALOG_URL", config["catalog_url"])
    print(f"Catalog URL: {catalog_url}")

    catalog_config = fetch_catalog_config(catalog_url)
    mqtt_config = catalog_config["mqtt"]

    bot = PatientMonitoringBot(
        token=config["token"],
        catalog_url=catalog_url,
        broker=mqtt_config["broker_host"],
        port=mqtt_config["broker_port"],
        topics=mqtt_config["topics"],
        services=catalog_config.get("services", {})
    )


    while True:
        time.sleep(10)