# IoT Platform for Remote Patient Monitoring

## 1. Overview

A microservice platform for the remote monitoring of patients. Each patient
wears a (simulated) device that measures **heart rate, body temperature and
blood pressure**. The platform:

- collects the readings in real time and publishes them over **MQTT**;
- stores them in a time-series database and computes rolling statistics,
  anomalies (z-score) and long-term trends;
- raises **alerts** when a vital sign leaves the patient's thresholds;
- sends **medicine, appointment and home-visit reminders**;
- reaches patients through a **Telegram bot** and doctors through a
  **Node-RED clinician portal**, where they follow live data, alerts and
  history, manage prescriptions and thresholds, and handle appointments and visits.

Services talk to each other through **REST** (request/response) and **MQTT**
(publish/subscribe, Eclipse Mosquitto broker). The **Health Catalog** is the
registry: it stores patients, doctors, thresholds, prescriptions, the MQTT
configuration and the REST endpoints of the services, which every Python
service reads at startup. All services run
in Docker containers. The original design is in `Proposal_IoT.pdf`.

## 2. How to run

**Requirement:** Docker with Docker Compose (e.g. Docker Desktop). Nothing else
has to be installed: the Python packages (pinned in `requirements.txt`) and the
Node-RED dashboard are installed inside the images.

```bash
docker compose up --build -d                            # build and start everything
docker compose up --build -d --scale telegram-bot=0     # same, without the Telegram bot
docker compose logs -f sensor-connector                 # follow a service
docker compose down                                     # stop and remove the containers
```

| What                                                   | Where                                                                                                                     |
| ------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------- |
| Clinician portal                                       | http://localhost:1880/dashboard (doctor login, see [Access and credentials](#access-and-credentials))                    |
| Node-RED editor                                        | http://localhost:1880 (no login)                                                                                          |
| Appointment calendar                                   | http://localhost:5000 (no login)                                                                                          |
| Catalog / Sensor Connector / ThingSpeak forwarder REST | http://localhost:8080, :5003, :5004 (no authentication)                                                                   |
| Telegram bot                                           | [@MyHealthCareMateBot](https://t.me/MyHealthCareMateBot): send `/start` to register as a patient                         |
| ThingSpeak charts                                      | `https://thingspeak.com/channels/<channel_id>` (public channels; link also in the bot's *Stats*)                         |

### Access and credentials

**Clinician portal** (http://localhost:1880/dashboard): the login page checks
username and password against the catalog (`POST /login_doctor`, data in
`database.json` → `doctors`). Each doctor sees only their own patients.

| Doctor        | Username       | Password | Patients                                                                                       |
| ------------- | -------------- | -------- | ---------------------------------------------------------------------------------------------- |
| Luca Bianco   | `luca.bianco`  | `luca`   | sensor01, sensor04, sensor05, sensor07, sensor08 (Cheban, Moretti, Maldini, De Laurentis, Grassi) |
| Matteo Rossi  | `matteo.rossi` | `matteo` | sensor02, sensor03, sensor06, sensor09 (Costamagna, Giordano, Tommasi, Scalzo)                  |

**Telegram bot** ([@MyHealthCareMateBot](https://t.me/MyHealthCareMateBot),
token in `conf.json`): it works only while the `telegram-bot` container is
running. Send `/start` and answer the questions:

1. name and surname;
2. date of birth (`DD-MM-YYYY`);
3. doctor: exactly `Luca Bianco` or `Matteo Rossi` (case is ignored);
4. sensor: a sensorID **not used by another patient** (`sensor01`–`sensor09`
   are taken). The bot suggests the first free one (e.g. `sensor10`); if the
   sensor is already taken it answers *"Sensor sensor01 is already used by
   another patient. Write another sensor name (e.g. sensor10):"* and asks again.
   Case and spaces are ignored (`Sensor10` → `sensor10`).

The Sensor Connector starts the new simulated device within 60 s, and the
patient appears in the doctor's portal. A chat already in `database.json` is
recognised and goes straight to the menu.

**Other services:** the Node-RED editor, the calendar, the REST APIs and the
MQTT broker (`localhost:1883`, anonymous) need no credentials. ThingSpeak
channels are created as public on the doctor's ThingSpeak account (user API
key in `database.json` → `doctors` → `thingspeak`); each patient's channel ID
and write key are in `database.json` → `patients` → `thingspeak`.

Notes:

- **Code changes** need `--build`: the images copy the source at build time.
- **One bot token, one bot:** if two people run the stack at the same time with
  the bot enabled, Telegram splits the messages between them (error 409). Only
  one person should run the bot; the others use `--scale telegram-bot=0`.
- **Node-RED flow:** the portal flow is copied into the `node_red_data` volume
  only when the volume is created. To load a newer `nodred_doctor_portal.json`
  into an existing volume, import it in the editor (☰ → *Import* → *Replace* →
  *Deploy*) or delete the volume (`docker volume rm <folder>_node_red_data`;
  this also deletes anything else saved in Node-RED). Changes made in the editor
  stay in the volume: export the flow to `nodred_doctor_portal.json` to commit them.
- **Demo mode** (`SIMULATION_DEMO_MODE: "true"` in `docker-compose.yml`, the
  default) makes clinical episodes and sensor faults frequent, so alerts show up
  within minutes.

## 3. Project map

| Service                  | Container                | Source                                                | Host port         | Role                                                               |
| ------------------------ | ------------------------ | ----------------------------------------------------- | ----------------- | ------------------------------------------------------------------ |
| `mqtt-broker`          | `message_broker`       | `mosquitto.conf`                                    | 1883              | MQTT broker (Eclipse Mosquitto 2)                                  |
| `catalog`              | `catalog`              | `catalog.py`, `database.json`                     | 8080              | Health Catalog: registry and configuration (CherryPy)              |
| `sensor-connector`     | `sensor-connector`     | `sensor_connector.py`, `Data_generator.py`        | 5003              | Simulated devices, preprocessing, REST + MQTT publisher (CherryPy) |
| `vital-sign-alert`     | `vital-sign-alert`     | `vital_sign_alert.py`                               | -                 | Control strategy: threshold alerts (MQTT)                          |
| `reminder`             | `reminder`             | `reminder.py`                                       | -                 | Control strategy: time-based reminders (MQTT)                      |
| `timeseries-adaptor`   | `timeseries-adaptor`   | `timeseries_adaptor.py`                             | - (5001 internal) | Data logger: SQLite history + REST (Flask)                         |
| `dataprocessor`        | `dataprocessor`        | `dataprocessor.py`                                  | - (5002 internal) | Rolling statistics, anomalies, trends (Flask)                      |
| `telegram-bot`         | `telegram-bot`         | `patient_control_telegram.py`                       | -                 | Patient-facing app (telepot)                                       |
| `node-red`             | `clinician-portal`     | `nodred_doctor_portal.json`, `Dockerfile.nodered` | 1880              | Clinician portal (Node-RED + Dashboard 2.0)                        |
| `thingspeak_forwarder` | `thingspeak_forwarder` | `thingspeak_forwarder.py`                           | 5004              | Cloud copy of the data on ThingSpeak (Flask)                       |
| `calendar-app`         | `calendar-app`         | `calendarApp.py`, `Calendar.html`                 | 5000              | Web calendar of the appointments (Flask)                           |

| Other file                        | Content                                                                      |
| --------------------------------- | ---------------------------------------------------------------------------- |
| `MyMQTT.py`                     | MQTT client wrapper (given by the course), used by the MyMQTT-based services |
| `conf.json`                     | Catalog URL and Telegram bot token/name                                      |
| `database.json`                 | Catalog data: MQTT config and service endpoints, doctors, patients           |
| `Dockerfile`                    | Image of all the Python services (Python 3.9)                                |
| `Dockerfile.nodered`            | Image of Node-RED 5.0.8 with Dashboard 2.0 v1.33.0 and the portal flow       |
| `docker-compose.yml`            | The whole stack: services, ports, volumes, environment                       |
| `requirements.txt`              | Python dependencies (pinned versions)                                        |
| `mosquitto.conf`                | Broker configuration                                                         |
| `logo2_login.jpg`               | Logo of the portal login page (the flow embeds it as base64)                 |
| `Proposal_IoT.pdf`              | Project proposal: use case, diagram, actors                                  |
| `.dockerignore`, `.gitignore` | Files excluded from the images and from Git                                  |

## 4. Services

### Health Catalog (`catalog.py`)

**Why:** single source of truth, so services do not hard-code shared data.
**What:** a CherryPy REST server on `database.json` (patients, doctors,
thresholds, prescriptions, appointments, home visits, notes, alert history,
MQTT topics). **How:** every change is saved to `database.json`, which is
mounted from the project folder, so data survives restarts. Main endpoints:

- **Config / registry:** `GET /config` returns `mqtt` (broker and topics) and
  `services` (REST base URL of every service, from `database.json` →
  `config.services`); `POST /register_device`, `GET /get_devices` (devices seen
  in the last 120 s).
- **Patients:** `GET /get_all_patients`, `/search_patient?chatID=`,
  `/patient_by_sensor?sensorID=`, `/patients`, `POST /add_patient` (default
  thresholds + ThingSpeak channel), `PUT /update_general_info` (both answer
  `409` if the sensorID belongs to another patient: one sensor per patient),
  `PUT /update_clinical_profile` (condition + thresholds), `DELETE /delete_patient/<chatID>`.
- **Thresholds and prescriptions:** `GET /get_thresholds`, `GET /get_reminders`,
  `POST /add_reminder`, `PUT /update_reminder/<chatID>`, `DELETE /delete_reminder/<chatID>`, `DELETE /delete_all_reminders`.
- **Appointments and visits:** `GET /get_appointments`, `/get_pending_requests`,
  `/get_confirmed_appointments`, `POST /add_appointment`, `PUT /update_appointment/<chatID>`,
  `GET /get_visits`, `/get_upcoming_visits`, `POST /add_visit`, `PUT /update_visit`, `PUT /update_visit_status`.
- **Doctors:** `POST /login_doctor`, `GET /get_doctors`; `GET /patients/<id>/thingspeak` for the forwarder.

### Sensor Connector (`sensor_connector.py` + `Data_generator.py`)

**Why:** device connector that brings the biometric sensors into the platform.
**What:** one simulated device per patient (`sensorID` from the catalog), one
reading every 5 s with the four vital signs and an ISO-8601 timestamp (Italian
time). **How:** at startup it reads the MQTT config and the patient list from
the catalog (10 retries, then it keeps retrying in the background). Every 5 s it
generates, checks (see [Preprocessing](#preprocessing)), stores and publishes
the readings on `iothealth/<sensorID>/sensors` (QoS 2). Every 60 s it refreshes
the patient list (new, removed and changed sensors) and re-registers in the
catalog (`POST /register_device`, heartbeat). REST (read-only):

| Endpoint                           | Response                                                                                            |
| ---------------------------------- | --------------------------------------------------------------------------------------------------- |
| `GET /health`                    | `{"status": "ok", "service": "sensor_connector"}`                                                 |
| `GET /sensors`                   | sensors with a stored reading                                                                       |
| `GET /sensors/latest`            | latest reading of every sensor                                                                      |
| `GET /sensors/<sensorID>/latest` | latest accepted reading (404 if none)                                                               |
| `GET /sensors/<sensorID>/status` | `online` (reading ≤ 15 s old), last reading time, accepted/discarded counts, last discard reason |

### Vital Sign Alert (`vital_sign_alert.py`)

**Why:** control strategy that warns patient and doctor of critical values.
**What/How:** subscribes to `iothealth/+/sensors`; for each reading it gets the
patient from the catalog (`/patient_by_sensor`) and compares the four vital
signs with the patient's min/max thresholds. An alert is published on
`clinician/patient/<chatID>/alert` only after **3 consecutive out-of-range
readings**, and at most **once every 5 minutes** per sensor and vital sign, so
single noisy values do not spam. Readings from unknown sensors are reported on
`iothealth/missing/alerts`.

### Reminder (`reminder.py`)

**Why:** control strategy for scheduled actions. **What/How:** every 60 s it
reads from the catalog the prescriptions, appointments and home visits of every
patient and publishes on `clinician/patient/<chatID>/alert`: a medicine reminder
at the prescribed time (HH:MM, Italian time), and an appointment / home-visit
reminder 2 days before and on the day (each sent once).

### TimeSeries Adaptor (`timeseries_adaptor.py`)

**Why:** data logger for long-term history. **What/How:** subscribes to
`iothealth/+/sensors` and stores every reading in SQLite (`/data/timeseries.db`,
volume `timeseries_data`). REST on port 5001: `GET /history/<sensorID>`
(`since`, `until`, `period=daily|weekly`, `limit`, default 10,000 rows, oldest
first), `/patients`, `/patients/<id>/latest`, `/patients/<id>/count`,
`DELETE /patients/<id>/history`, `/health`.

### Data Processor (`dataprocessor.py`)

**Why:** turns raw readings into statistics for patients and doctors.
**What/How:**

- **Real time:** subscribes to `iothealth/+/sensors` and keeps a 15-minute
  in-memory window per patient and vital sign: mean, std, min, max, rate of
  change and **z-score** against the patient's baseline (mean = centre of the
  threshold range, std = width / 3). `|z| > 2` is an anomaly (`high` above 3).
  Each reading produces a message on `iothealth/<sensorID>/stats`.
- **Long term:** gets the history from the TimeSeries Adaptor and computes mean,
  std, min, max and linear trend (`rising` / `falling` / `stable`) over the last
  day or week, on demand and every hour (cached for 1 h).
- **REST (port 5002):** `/patients/<id>/rolling-stats`, `/patients/<id>/trends?period=`,
  `/patients/<id>/unified-stats` (both merged, used by the bot), `/health`.

### Telegram bot (`patient_control_telegram.py`)

**Why:** simple patient interface. **What:** `/start` registers a new patient
(name, birth date, doctor, sensorID). The menu offers: **Vitals** (latest reading
from the Sensor Connector), **Prescriptions** (list, add, delete), **Appointments**
(request, cancel), **Stats** (from the Data Processor, plus ThingSpeak link),
**Alerts** (history), **Profile** and **Home visits** (accept or reject).
**How:** REST towards catalog, Sensor Connector and Data Processor; MQTT
subscriber of alerts and reminders (medicine reminders have *Taken / Not taken /
Passed* buttons, sensor alerts can be muted for 2 minutes), of the Data Processor
stats (anomaly notice at most every 15 minutes) and of the doctor's appointment
and visit messages, which it also saves in the catalog.

### Clinician portal (`nodred_doctor_portal.json`)

**Why:** visualisation and management interface for doctors. **What:** Node-RED
Dashboard 2.0 pages: **Login**, **Doctor Page** (own patients, appointment
requests, calendar, upcoming visits, live vitals, alert popup and table),
**Create Appointment** (confirm a request with date and time, or reject it;
upcoming appointments and calendar), **Patient Detail** (info, notes, live
vitals, device status, appointments, visits, prescriptions add/edit/delete (refreshed
every 5 s, so changes made from the bot show up),
clinical profile with condition and thresholds, vital trends, remove patient)
and **Visit** pages (book, edit, cancel home visits, visit reports). **How:**
MQTT subscriber of readings, alerts, stats and visit rejections; REST consumer of
the catalog, the Sensor Connector (`/sensors/latest`, `/status`) and the
TimeSeries Adaptor (charts); MQTT publisher of appointment confirmations or
rejections and of visit bookings or cancellations to the bot. A *ThingSpeak
Integration* tab receives the forwarder's writes on `POST /thingspeak/update`.

### ThingSpeak forwarder (`thingspeak_forwarder.py`)

**Why:** cloud copy of the data, viewable on ThingSpeak. **What/How:**
subscribes to readings and stats and writes them to the patient's channel
(fields 1–4 vital signs, 5 rolling mean HR, 6 HR z-score), at most once every
15 s per channel (latest reading wins). The channel is created by the catalog
when a patient is added, using the doctor's ThingSpeak account. REST:
`/health`, `/status`, `POST /patients/<id>/flush`, `DELETE /patients/<id>/channel-cache`.

### Calendar (`calendarApp.py` + `Calendar.html`)

A Flask page (FullCalendar) at http://localhost:5000 that shows the confirmed
appointments of all patients, read from the catalog (`GET /patients`) and served
as events on `GET /appointments`, refreshed every 5 s; clicking an appointment shows its details.
The portal embeds it in the *Doctor Page* and *Create Appointment* pages.

### Broker and MyMQTT

`mosquitto.conf`: listener 1883, anonymous access, persistence in the
`mosquitto_data` volume, readable log timestamps. `MyMQTT.py` wraps paho-mqtt
(QoS 2, `clean_session=True`) and **re-subscribes after every reconnection**, so
subscribers survive a broker restart. Sensor Connector, Vital Sign Alert,
Reminder and bot use it; Data Processor, TimeSeries Adaptor and ThingSpeak
forwarder use paho-mqtt directly with QoS 1.

## 5. Details

### MQTT topics

Topic names come from the catalog (`database.json` → `config.mqtt.topics`);
`+` is replaced by the sensorID or chatID when publishing.

| Topic                                                    | Publisher                  | Subscribers                                                                         | Payload                                                                                     |
| -------------------------------------------------------- | -------------------------- | ----------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| `iothealth/<sensorID>/sensors`                         | sensor-connector           | vital-sign-alert, dataprocessor, timeseries-adaptor, thingspeak_forwarder, node-red | one reading (see [Data contract](#data-contract))                                            |
| `iothealth/<sensorID>/stats`                           | dataprocessor              | telegram-bot, node-red, thingspeak_forwarder                                        | `{patient_id, window_seconds, computed_at, stats, anomalies}`                             |
| `clinician/patient/<chatID>/alert`                     | vital-sign-alert, reminder | telegram-bot, node-red (only messages with `vital_sign`)                          | alert `{chatID, sensorID, vital_sign, value, timestamp, msg}`; reminder `{chatID, msg}` |
| `iothealth/missing/alerts`                             | vital-sign-alert           | none (diagnostic)                                                                   | unknown or missing sensorID                                                                 |
| `clinician/patient/<chatID>/appointments/confirmation` | node-red                   | telegram-bot                                                                        | `{chatID, date, time, status}`                                                            |
| `clinician/patient/<chatID>/appointments/rejection`    | node-red                   | telegram-bot                                                                        | `{chatID, reason, motivation}`                                                            |
| `clinician/patient/<chatID>/appointments/cancellation` | none                       | telegram-bot                                                                        | `{chatID, reason}`                                                                        |
| `clinician/patient/appointments/request`               | telegram-bot               | none (the portal reads requests from the catalog)                                   | `{patient_name, chatID, reason, status}`                                                  |
| `clinician/patient/appointments/cancelled`             | telegram-bot               | none                                                                                | `{chatID, patient_name, reason, date, time, cancelled_by}`                                |
| `clinician/patient/<chatID>/visits/booking`            | node-red                   | telegram-bot                                                                        | `{chatID, visitID, date, time, reason, doctor}`                                           |
| `clinician/patient/<chatID>/visits/rejection`          | telegram-bot               | node-red                                                                            | `{chatID, patient_name, visitID, date, time, reason, doctor, status, motivation}`         |
| `clinician/patient/<chatID>/visits/cancellation`       | node-red                   | telegram-bot                                                                        | `{chatID, visitID, date, time, reason, doctor}`                                           |

Watch the live stream: `docker exec message_broker mosquitto_sub -t 'iothealth/+/sensors' -v`

### Data contract

A reading, as published, stored and returned by `/sensors/<id>/latest`:

```json
{"sensorID": "sensor06", "timestamp": "2026-10-20T11:28:17.878488+02:00", "heart_rate": 99, "body_temperature": 36.67, "blood_pressure_systolic": 167, "blood_pressure_diastolic": 110}
```

`timestamp` is an ISO-8601 **string** with offset (Italian time). Heart rate and
pressures are integers (bpm, mmHg), temperature has 2 decimals (°C). After
preprocessing all four values are always present and plausible. No other fields.

### Simulation model (`Data_generator.py`)

- **Temperature:** `36.6 + 0.3·sin((h − 12)·π/12)` °C (circadian, peak ~18:00) + noise σ 0.05.
- **Heart rate:** `baseline + 5·sin((h − 12)·π/12)` + 12 bpm per °C above 37.5 during fever + noise σ 3.
- **Pressure:** systolic `= sys_baseline + 0.5·(HR − 72)` + noise σ 3; diastolic `= 0.67·systolic` + noise σ 2.
- **Personal offsets:** each sensor gets stable offsets (from SHA-256 of
  `"<sensorID>:<trait>"`, clamped to ±1.5 σ): heart rate × the condition's
  `hr_std`, systolic × 3 mmHg, temperature × 0.1 °C. Same patient, same baselines on every run.

| Condition (`condition` in the catalog) | HR mean | HR spread | Systolic | Temp. offset | Possible episodes             |
| ---------------------------------------- | ------- | --------- | -------- | ------------ | ----------------------------- |
| healthy (default)                        | 72      | 2.5       | 120      | 0            | fever                         |
| tachycardia                              | 95      | 5         | 120      | 0            | fever                         |
| bradycardia                              | 50      | 3         | 120      | 0            | fever                         |
| hypertension                             | 72      | 3         | 150      | 0            | fever                         |
| hypotension                              | 72      | 3         | 80       | 0            | fever                         |
| hyperthyroidism                          | 102     | 5         | 135      | +0.3         | fever                         |
| hypothyroidism                           | 52      | 3         | 120      | −0.5        | fever                         |
| diabetes                                 | 85      | 4         | 145      | 0            | fever                         |
| renal_failure                            | 90      | 4         | 155      | 0            | fever, hypertensive_crisis    |
| stress_palpitations                      | 72      | 2.5       | 120      | 0            | fever, palpitations_daytime   |
| anxiety_palpitations                     | 72      | 2.5       | 120      | 0            | fever, palpitations_nocturnal |

Episodes rise and fall with a sine shape (intensity 50–120 % of the peak).
Durations are in readings (5 s each):

| Episode                | Peak     | Duration demo / realistic | Start probability per reading, demo / realistic | Hours (realistic only) |
| ---------------------- | -------- | ------------------------- | ----------------------------------------------- | ---------------------- |
| fever                  | +2.0 °C | 24–48 / 720–2880        | 1/400 / 1/500000                                | any                    |
| palpitations_daytime   | +40 bpm  | 6–18 / 12–60            | 1/100 / 1/5000                                  | 08–22                 |
| palpitations_nocturnal | +40 bpm  | 6–18 / 12–60            | 1/100 / 1/6500                                  | 22–07                 |
| hypertensive_crisis    | +45 mmHg | 12–30 / 120–720         | 1/100 / 1/120000                                | any                    |

Run the model alone: `python Data_generator.py [condition] [interval_seconds]`.

### Preprocessing

`accept_reading()` in the Sensor Connector checks each reading; the first failed
check discards it (not stored, not published, logged as a warning):

1. **Completeness:** all four values present and numeric.
2. **Plausibility:** heart rate 20–250, temperature 30–45, systolic 50–260,
   diastolic 30–180, diastolic below systolic. These are physical limits, not
   clinical thresholds.
3. **Jump:** change from the last accepted reading at most 60 bpm, 2 °C,
   60 / 40 mmHg. After 3 consecutive discards this check is skipped, so a real
   step change can never lock a sensor out.

**Simulated faults** (`FaultScheduler`) test the preprocessing: a `missing`
value, an impossible `spike` (HR 300, 50 °C, 320 / 200 mmHg) or a
`disconnection` (all zeros), on one random sensor for 1–3 readings. Demo mode:
first fault after 1–3 min, then one every 3–4.5 min. Realistic mode: after
2–6 h, then every 6–12 h. Watch them with
`docker compose logs -f sensor-connector | grep -E "SENSOR FAULT|discarded"`.

### Environment variables

| Variable                                           | Service                                                    | Default                                                 | Effect                                            |
| -------------------------------------------------- | ---------------------------------------------------------- | ------------------------------------------------------- | ------------------------------------------------- |
| `SIMULATION_DEMO_MODE`                           | sensor-connector                                           | `true`                                                | frequent episodes and faults, no hour limits      |
| `SIMULATION_FAULTS`                              | sensor-connector                                           | `true`                                                | `false` disables the simulated faults           |
| `CATALOG_URL`                                    | sensor-connector, vital-sign-alert, reminder, telegram-bot | `catalog_url` in `conf.json`                        | catalog address                                   |
| `HEALTH_CATALOG_URL`                             | thingspeak_forwarder                                       | `http://catalog:8080`                                 | catalog address                                   |
| `SENSOR_URL` / `DATAPROCESSOR_URL`             | telegram-bot                                               | `config.services` in the catalog                      | override the REST addresses (e.g. outside Docker) |
| `SENSOR_CONNECTOR_ID` / `SENSOR_CONNECTOR_URL` | sensor-connector                                           | `sensor_connector` / `http://sensor-connector:5003` | name and URL in the device registry               |

Boolean variables accept `1`, `true`, `yes`. The `MQTT_BROKER_*` and
`THINGSPEAK_WRITE_INTERVAL` variables in `docker-compose.yml` are not read by the code.

### Credentials

`conf.json` contains the team's demo Telegram bot token, and `database.json`
contains ThingSpeak keys and doctor logins in clear text (the logins are listed
in [Access and credentials](#access-and-credentials)). The repository is
private; the keys should be revoked or replaced before sharing the code elsewhere.

### Known limitations

- **No security:** anonymous broker, REST without authentication or TLS, clear-text passwords.
- **Simulated sensors only:** no code for a real device or Raspberry Pi.
- **Patients cannot be added from the portal:** the catalog needs the Telegram
  chatID, which exists only after the patient writes to the bot; patients register with `/start`.
- **Appointment confirmation depends on the bot:** the portal only publishes the
  MQTT message and the bot saves it in the catalog; the bot confirms the first
  pending request of that patient.
- **Portal alerts and live data need a logged-in doctor:** they are filtered with
  the list loaded by the Doctor Page; alerts received while nobody is logged in are not kept.
- **Long-term trends use at most 10,000 readings** (about 14 h at one reading
  every 5 s), the oldest of the period, so the weekly trend does not cover the whole week.
- **In-memory state:** latest readings and preprocessing anchors (Sensor
  Connector), rolling windows (Data Processor) and the device registry (catalog)
  are lost on restart. Discarded readings leave 5–15 s gaps in the series, and
  a large condition change (e.g. hypotension → renal_failure) is discarded for
  3 readings by the jump check before the re-anchor.
- **Configuration:** the Python services read the MQTT settings and the REST
  addresses of the other services from the catalog (with the Docker addresses as
  fallback); only the catalog address is in `conf.json`. Node-RED still has its
  addresses and topics written in the flow, and only the Sensor Connector
  registers itself in the device registry.
- **Catalog data in a tracked file:** every run can modify `database.json`.
- **Calendar:** shows the confirmed appointments of all doctors, not only the logged-in doctor's.
- **ThingSpeak forwarder:** its Telegram summary is sent to a bot REST endpoint
  that does not exist, so it is silently skipped.
- **Logs** are in UTC, reading timestamps in Italian time.
