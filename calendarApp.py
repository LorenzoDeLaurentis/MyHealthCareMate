from flask import Flask, Response, render_template
import json
import requests
from datetime import datetime
from collections import OrderedDict


app = Flask(__name__, template_folder='.')

try:
    conf = json.load(open("conf.json"))
    CATALOG_URL = conf["catalog_url"]
except Exception as e:
    print(f"[WARNING] Can not load conf.json using catalog URL: {e}")


def load_data():
    try:
        url = f"{CATALOG_URL}/patients"
        response = requests.get(url)

        if response.status_code == 200:
            patients_data = response.json()

            if isinstance(patients_data, list):
                return {"patients": patients_data}
            return patients_data

        else:
            print(f"[ERROR] Catalog returned status code {response.status_code}")
            return {"patients": []}

    except Exception as e:
        print(f"[ERROR] Failed to connect to Catalog via REST: {e}")
        return {"patients": []}


@app.route("/")
def home():
    return render_template('Calendar.html')


@app.route("/appointments", methods=["GET"])
def get_appointments():
    data = load_data()

    patient_appointment = []

    for patient in data.get("patients", []):  # get() avoids a KeyError for patients without appointments
        for app in patient.get("appointments", []):
            if str(app.get("status", "")).strip().lower() != "confirmed":
                continue


            raw_date = str(app.get("date", ""))
            y_m_d = raw_date 
            display_date = raw_date

            try:
                d_m_y_date = datetime.strptime(raw_date, "%d-%m-%Y")
                y_m_d = d_m_y_date.strftime("%Y-%m-%d")  # FullCalendar needs this order in "start"
                display_date = d_m_y_date.strftime("%d-%m-%Y")

            except ValueError:
                try:
                    # Already YYYY-MM-DD
                    d_m_y_date = datetime.strptime(raw_date, "%Y-%m-%d")
                    y_m_d = d_m_y_date.strftime("%Y-%m-%d")
                    display_date = d_m_y_date.strftime("%d-%m-%Y")
                except ValueError:
                    pass


            time_string = app.get("time", "00:00")
            start_datetime = f"{y_m_d}T{time_string}"

            info = {
                "status": app.get('status'),
                "title": f"Appointment: {app.get('reason', 'Unknown')} ({patient.get('name', 'Unknown')})",
                "start": start_datetime,  # Required by FullCalendar
                "reason": app.get('reason', 'Unknown'),
                "doctor": patient.get("doctor", "Unknown"),
                "patient_name": patient.get("name", "Unknown"),
                "date": display_date,
                "time": time_string,
            }

            patient_appointment.append(info)

    json_data = json.dumps(patient_appointment, sort_keys=False)
    return Response(json_data.encode("utf-8"), mimetype="application/json")


if __name__ == "__main__":
    app.run(host='0.0.0.0', port=5000, debug=False)