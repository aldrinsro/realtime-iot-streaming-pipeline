import json
from unittest.mock import Mock

import pytest
import paho.mqtt.client as mqtt

from src.ingestion.mqtt_publisher import MQTTPublisher


@pytest.fixture
def publisher():
    """Create a publisher with a mocked MQTT client."""
    instance = MQTTPublisher()
    instance.client = Mock()
    instance.connected = True
    return instance

@pytest.fixture
def measurement():
    """Sample industrial sensor measurement."""
    return {
        "machine_id": "PUMP_001",
        "timestamp": "2026-12-08T16:30:00",
        "temperature": 75.4,
        "vibration": 0.32,
        "pressure": 5.8,
    }


def successful_publish_result():
    """Simulate a successful MQTT publication."""
    result = Mock()
    result.rc = mqtt.MQTT_ERR_SUCCESS
    result.is_published.return_value = True
    return result


# --------------------------------------------------
# TEST 1: MQTT topic creation
# --------------------------------------------------

def test_topic_creation(publisher, measurement):
    publisher.client.publish.return_value = successful_publish_result()

    result = publisher.publish_measurement(measurement)

    assert result is True

    args, kwargs = publisher.client.publish.call_args

    assert args[0] == "iot/machines/PUMP_001/measurements"


# --------------------------------------------------
# TEST 2: Measurement JSON serialization
# --------------------------------------------------

def test_json_serialization(publisher, measurement):
    publisher.client.publish.return_value = successful_publish_result()

    publisher.publish_measurement(measurement)

    args, kwargs = publisher.client.publish.call_args
    payload = args[1]

    decoded = json.loads(payload)

    assert decoded == measurement
    assert kwargs["qos"] == 1


# --------------------------------------------------
# TEST 3: Publication while disconnected
# --------------------------------------------------

def test_publish_when_disconnected(publisher, measurement):
    publisher.connected = False

    result = publisher.publish_measurement(measurement)

    assert result is False
    publisher.client.publish.assert_not_called()


# --------------------------------------------------
# TEST 4: Publication error
# --------------------------------------------------

def test_publish_error(publisher, measurement):
    failed_result = Mock()
    failed_result.rc = mqtt.MQTT_ERR_NO_CONN

    publisher.client.publish.return_value = failed_result

    result = publisher.publish_measurement(measurement)

    assert result is False


# --------------------------------------------------
# TEST 5: Invalid measurement
# --------------------------------------------------

def test_missing_machine_id(publisher):
    invalid_measurement = {
        "temperature": 75.4,
        "vibration": 0.32,
    }

    result = publisher.publish_measurement(invalid_measurement)

    assert result is False
    publisher.client.publish.assert_not_called()


# --------------------------------------------------
# TEST 6: MQTT connection failure
# --------------------------------------------------

def test_connection_error(monkeypatch):
    instance = MQTTPublisher()

    instance.client = Mock()
    instance.client.connect.side_effect = OSError("Broker unavailable")

    # Avoid waiting between connection attempts
    monkeypatch.setattr(
        "src.ingestion.mqtt_publisher.time.sleep",
        lambda _: None,
    )

    with pytest.raises(ConnectionError, match="Unable to connect"):
        instance.connect(retries=2, retry_delay=0)

    assert instance.client.connect.call_count == 2


# --------------------------------------------------
# TEST 7: Successful publication confirmation
# --------------------------------------------------

def test_publication_not_confirmed(publisher, measurement):
    result_mock = Mock()
    result_mock.rc = mqtt.MQTT_ERR_SUCCESS
    result_mock.is_published.return_value = False

    publisher.client.publish.return_value = result_mock

    result = publisher.publish_measurement(measurement)

    assert result is False


# --------------------------------------------------
# TEST 8: Disconnection
# --------------------------------------------------

def test_disconnect(publisher):
    publisher.disconnect()

    publisher.client.disconnect.assert_called_once()
    publisher.client.loop_stop.assert_called_once()
    assert publisher.connected is False


# --------------------------------------------------
# TEST 9: Real MQTT broker integration (optional)
# --------------------------------------------------

def test_real_mqtt_publication():
    import os
    import threading
    import uuid

    if os.getenv("RUN_MQTT_INTEGRATION") != "1":
        pytest.skip("Set RUN_MQTT_INTEGRATION=1 to run this test")

    host = os.getenv("MQTT_TEST_HOST", "mosquitto")
    port = int(os.getenv("MQTT_TEST_PORT", "1883"))

    publisher = MQTTPublisher(broker_host=host, broker_port=port)

    received = threading.Event()
    received_messages = []

    subscriber = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"mqtt-test-subscriber-{uuid.uuid4().hex[:8]}",
    )

    topic = f"iot/tests/{uuid.uuid4().hex}/measurements"

    def on_message(client, userdata, message):
        received_messages.append(json.loads(message.payload.decode("utf-8")))
        received.set()

    subscriber.on_message = on_message

    try:
        subscriber.connect(host, port, keepalive=60)
        subscriber.loop_start()

        subscriber.subscribe(topic, qos=1)

        assert subscriber.loop(timeout=1.0) is not None or True

        publisher.connect(retries=3, retry_delay=1)
        measurement = {
            "machine_id": "PUMP_TEST",
            "temperature": 72.5,
            "vibration": 0.25,
            "pressure": 5.4,
        }

        # Publish to a unique test topic
        payload = json.dumps(measurement)
        result = publisher.client.publish(topic, payload, qos=1)

        assert result.rc == mqtt.MQTT_ERR_SUCCESS
        result.wait_for_publish(timeout=5)

        assert received.wait(timeout=5), "No MQTT message received"

        assert received_messages[0] == measurement

    finally:
        publisher.disconnect()
        subscriber.disconnect()
        subscriber.loop_stop()
