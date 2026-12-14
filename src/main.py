
import argparse
import logging
import os

from src.simulator.simulator_capteurs import FleetSimulator
from src.ingestion.mqtt_publisher import MQTTPublisher


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)


def main():
    parser = argparse.ArgumentParser(
        description="Industrial IoT simulation with MQTT"
    )

    parser.add_argument("--count", type=int, default=3)
    parser.add_argument("--machines", nargs="+", default=None)
    parser.add_argument("--scenario", default="random")
    parser.add_argument("--interval", type=int, default=5)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--duration", type=int, default=None)
    parser.add_argument("--fast", action="store_true")

    args = parser.parse_args()

    machine_ids = args.machines or [
        f"PUMP_{i:03d}" for i in range(1, args.count + 1)
    ]

    fleet = FleetSimulator(
        machine_ids=machine_ids,
        scenario=args.scenario,
        interval_seconds=args.interval,
        seed=args.seed,
    )

    publisher = MQTTPublisher(
        broker_host=os.getenv("MQTT_HOST", "mosquitto"),
        broker_port=int(os.getenv("MQTT_PORT", "1883")),
    )

    try:
        publisher.connect()

        logging.info(
            "Starting simulation for %s pumps",
            len(machine_ids),
        )

        for measurement in fleet.stream(
            duration_seconds=args.duration,
            realtime=not args.fast,
        ):
            success = publisher.publish_measurement(measurement)

            if success:
                logging.info(
                    "Measurement published: %s",
                    measurement["machine_id"],
                )

    except KeyboardInterrupt:
        logging.info("Simulation stopped by user")

    except Exception:
        logging.exception("Simulation failed")

    finally:
        publisher.disconnect()


if __name__ == "__main__":
    main()
