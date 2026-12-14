
import json
import logging
import os
import signal
import threading

import paho.mqtt.client as mqtt
from kafka import KafkaProducer


# --------------------------------------------------
# LOGGING CONFIGURATION
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# ENVIRONMENT CONFIGURATION
# --------------------------------------------------

MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_SUBSCRIBE_TOPIC", "raffinerie/capteurs/#")

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092",
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "sensor-measurements",
)


# --------------------------------------------------
# SHUTDOWN MANAGEMENT
# --------------------------------------------------

stop_event = threading.Event()


def handle_shutdown(signum, frame):
    logger.info("Shutdown signal received...")
    stop_event.set()


signal.signal(signal.SIGINT, handle_shutdown)
signal.signal(signal.SIGTERM, handle_shutdown)


# --------------------------------------------------
# KAFKA PRODUCER
# --------------------------------------------------

logger.info("Initializing Kafka producer...")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(
        value,
        ensure_ascii=False,
    ).encode("utf-8"),
    key_serializer=lambda key: key.encode("utf-8") if key else None,
    acks="all",
    retries=3,
)

logger.info("Kafka producer initialized")


# --------------------------------------------------
# MQTT CALLBACKS
# --------------------------------------------------

def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code.is_failure:
        logger.error("MQTT connection failed: %s", reason_code)
        return

    logger.info("Connected to Mosquitto: %s:%s", MQTT_HOST, MQTT_PORT)

    client.subscribe(MQTT_TOPIC, qos=1)
    logger.info("Subscribed to MQTT topic: %s", MQTT_TOPIC)


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    logger.warning("MQTT disconnected: %s", reason_code)


def on_message(client, userdata, message):
    logger.info("MQTT message received on: %s", message.topic)

    # Decode payload
    try:
        payload = message.payload.decode("utf-8")
    except UnicodeDecodeError:
        logger.exception("Payload decoding error")
        return

    # Validate JSON
    try:
        data = json.loads(payload)

        if not isinstance(data, dict):
            logger.error("Invalid sensor message: JSON must be an object")
            return

    except json.JSONDecodeError:
        logger.exception("Invalid JSON received from MQTT")
        return

    logger.info("JSON validation successful")

    # Send message to Kafka
    try:
        machine_id = data.get("machine_id")

        future = producer.send(
            KAFKA_TOPIC,
            key=machine_id,
            value=data,
        )

        metadata = future.get(timeout=10)

        logger.info(
            "Message sent to Kafka | topic=%s | partition=%s | offset=%s",
            metadata.topic,
            metadata.partition,
            metadata.offset,
        )

    except Exception:
        logger.exception("Kafka publishing error")


# --------------------------------------------------
# MAIN APPLICATION
# --------------------------------------------------

def main():
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="mqtt-to-kafka-consumer",
    )

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    try:
        logger.info("Connecting to Mosquitto at %s:%s", MQTT_HOST, MQTT_PORT)

        client.connect(
            MQTT_HOST,
            MQTT_PORT,
            keepalive=60,
        )

        # Blocking MQTT loop: callbacks are executed here
        client.loop_forever()

    except Exception:
        logger.exception("MQTT application error")

    finally:
        logger.info("Closing MQTT and Kafka connections...")

        try:
            client.disconnect()
            client.loop_stop()
        except Exception:
            logger.exception("Error while closing MQTT")

        try:
            producer.flush(timeout=10)
            producer.close(timeout=10)
            logger.info("Kafka producer closed")
        except Exception:
            logger.exception("Error while closing Kafka producer")

        logger.info("Application stopped")


if __name__ == "__main__":
    main()
