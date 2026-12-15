import json

try:
    import paho.mqtt.client as PahoMQTT  # type: ignore[import-not-found]
except ImportError as exc:
    raise ModuleNotFoundError(
        "paho-mqtt is required to use MyMQTT. Install it with 'pip install paho-mqtt'."
    ) from exc


class MyMQTT:
    def __init__(self, clientID, broker, port, notifier):
        self.broker = broker
        self.port = port
        self.notifier = notifier
        self.clientID = clientID
        self._topic = ""
        self._topics = []
        self._isSubscriber = False
        try:
            self._paho_mqtt = PahoMQTT.Client(PahoMQTT.CallbackAPIVersion.VERSION1, clientID, True)
        except AttributeError:
            self._paho_mqtt = PahoMQTT.Client(clientID, True)
        self._paho_mqtt.on_connect = self.myOnConnect
        self._paho_mqtt.on_message = self.myOnMessageReceived

    def myOnConnect(self, paho_mqtt, userdata, flags, rc):
        print("Connected to %s with result code: %d" % (self.broker, rc))
        if rc == 0:
            # clean_session=True: the broker drops our subscriptions on disconnect,
            # so they are restored after every (re)connection
            for topic in self._topics:
                paho_mqtt.subscribe(topic, 2)

    def myOnMessageReceived(self, paho_mqtt, userdata, msg):
        self.notifier.notify(msg.topic, msg.payload)


    def myPublish(self, topic, msg):
        self._paho_mqtt.publish(topic, json.dumps(msg), 2)

    def mySubscribe(self, topic):

        self._paho_mqtt.subscribe(topic, 2)
        self._isSubscriber = True
        self._topic = topic
        if topic not in self._topics:
            self._topics.append(topic)
        print("subscribed to %s" % (topic))

    def start(self):
        self._paho_mqtt.connect(self.broker, self.port)
        self._paho_mqtt.loop_start()

    def unsubscribe(self):
        if (self._isSubscriber):
            for topic in self._topics:
                self._paho_mqtt.unsubscribe(topic)
            self._topics = []

    def stop(self):
        self.unsubscribe()

        self._paho_mqtt.loop_stop()
        self._paho_mqtt.disconnect()