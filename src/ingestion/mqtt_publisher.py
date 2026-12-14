
import json
import logging
import time

import paho.mqtt.client as mqtt


logger = logging.getLogger(__name__)


class MQTTPublisher:
    """Publish industrial sensor measurements to an MQTT broker."""

    def __init__(
        self,
        broker_host="mosquitto",
        broker_port=1883,
        qos=1,
    ):
        self.broker_host = broker_host
        self.broker_port = broker_port
        self.qos = qos
        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id="industrial-sensor-publisher",
        )
        self.connected = False

        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            self.connected = False
            logger.error("MQTT connection failed: %s", reason_code)
        else:
            self.connected = True
            logger.info("Connected to MQTT broker")

    def _on_disconnect(
        self, client, userdata, disconnect_flags, reason_code, properties
    ):
        self.connected = False
        logger.warning("Disconnected from MQTT broker: %s", reason_code)

    def connect(self, retries=10, retry_delay=3):
        """Connect to the MQTT broker with retry handling."""

        for attempt in range(1, retries + 1):
            try:
                logger.info(
                    "Connecting to %s:%s (attempt %s/%s)",
                    self.broker_host,
                    self.broker_port,
                    attempt,
                    retries,
                )

                self.client.connect(
                    self.broker_host,
                    self.broker_port,
                    keepalive=60,
                )
                self.client.loop_start()

                if not self._wait_for_connection():
                    raise ConnectionError("MQTT connection timeout")

                return True

            except Exception as error:
                logger.error("MQTT connection error: %s", error)

                if attempt < retries:
                    time.sleep(retry_delay)

        raise ConnectionError("Unable to connect to MQTT broker")

    def _wait_for_connection(self, timeout=10):
        """Wait until the connection callback confirms the connection."""

        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            if self.connected:
                return True
            time.sleep(0.1)

        return False

    def publish_measurement(self, measurement):
        """Convert a measurement to JSON and publish it."""

        if not self.connected:
            logger.error("Cannot publish: MQTT broker is disconnected")
            return False

        try:
            machine_id = measurement["machine_id"]

            topic = f"iot/machines/{machine_id}/measurements"

            payload = json.dumps(
                measurement,
                ensure_ascii=False,
            )

            result = self.client.publish(
                topic,
                payload,
                qos=self.qos,
            )

            if result.rc != mqtt.MQTT_ERR_SUCCESS:
                logger.error("MQTT publish failed: %s", result.rc)
                return False

            result.wait_for_publish(timeout=5)

            if not result.is_published():
                logger.error("MQTT message was not confirmed as published")
                return False

            logger.info("Published measurement for %s", machine_id)
            return True

        except (KeyError, TypeError, ValueError) as error:
            logger.exception("Invalid measurement: %s", error)
            return False

        except Exception as error:
            logger.exception("Unexpected MQTT publishing error: %s", error)
            return False

    def disconnect(self):
        """Disconnect from the MQTT broker."""

        self.client.disconnect()
        self.client.loop_stop()
        self.connected = False
        logger.info("MQTT publisher disconnected")
