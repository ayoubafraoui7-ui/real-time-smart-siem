import argparse
import json
import os
import time
from kafka import KafkaProducer
from kafka.errors import KafkaError

try:
    from log_generator import event_stream
    from scenarios import SCENARIOS, get_all_scenario_events
except ImportError:  # pragma: no cover - supports package import producer.kafka_producer
    from producer.log_generator import event_stream
    from producer.scenarios import SCENARIOS, get_all_scenario_events

KAFKA_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = os.getenv("TOPIC_AUTH_LOGS", "auth-logs")


def _serialize_key(key):
    if key is None:
        return None
    if isinstance(key, str):
        return key.encode("utf-8")
    return str(key).encode("utf-8")


def _extract_key(event):
    """Utilise source_ip comme clé Kafka si présent et non vide."""
    if not isinstance(event, dict):
        return None
    source_ip = event.get("source_ip")
    if isinstance(source_ip, str) and source_ip.strip():
        return source_ip.strip()
    return None


def create_producer(bootstrap_servers=KAFKA_SERVER, benchmark=False):
    config = {
        "bootstrap_servers": bootstrap_servers,
        "value_serializer": lambda event: json.dumps(event).encode("utf-8"),
        "key_serializer": _serialize_key,
        "retries": 3,
    }
    if benchmark:
        config.update(
            {
                "acks": 1,
                "linger_ms": 20,
                "batch_size": 65536,
            }
        )
    else:
        config.update({"acks": "all"})

    return KafkaProducer(**config)


def send_event(producer, event, topic=TOPIC_NAME, verbose=True):
    """Envoie un seul événement de manière synchrone (mode démo / tests)."""
    try:
        key = _extract_key(event)
        future = producer.send(topic, key=key, value=event)
        metadata = future.get(timeout=10)

        if verbose:
            print(
                f"Event sent | Topic: {metadata.topic} | "
                f"Partition: {metadata.partition} | "
                f"Offset: {metadata.offset} | Key: {key}"
            )
        return True
    except (KafkaError, TypeError, ValueError) as error:
        print(f"Error sending event: {error}")
        return False


def run_scenario(producer, scenario_name, topic=TOPIC_NAME, delay=0.2):
    events = (
        get_all_scenario_events()
        if scenario_name == "all"
        else SCENARIOS[scenario_name]()
    )
    sent = 0
    errors = 0
    start = time.perf_counter()

    for event in events:
        if send_event(producer, event, topic=topic, verbose=True):
            sent += 1
        else:
            errors += 1
        if delay > 0:
            time.sleep(delay)

    producer.flush()
    elapsed = max(time.perf_counter() - start, 1e-6)
    print(
        f"\nScenario '{scenario_name}' finished | sent={sent} | errors={errors} | "
        f"elapsed={elapsed:.2f}s"
    )


def run_stream(
    producer,
    rate,
    duration,
    max_events,
    invalid_ratio,
    late_ratio,
    topic=TOPIC_NAME,
    benchmark=False,
):
    stats = {"sent": 0, "errors": 0, "invalid": 0, "late": 0}
    start = time.perf_counter()
    last_report = start

    def _on_success(_metadata):
        stats["sent"] += 1

    def _on_error(exc):
        stats["errors"] += 1
        if not benchmark:
            print(f"Error sending event: {exc}")

    try:
        for event, kind in event_stream(
            rate=rate,
            duration=duration,
            max_events=max_events,
            invalid_ratio=invalid_ratio,
            late_ratio=late_ratio,
        ):
            if kind == "invalid":
                stats["invalid"] += 1
            elif kind == "late":
                stats["late"] += 1

            if benchmark:
                key = _extract_key(event)
                producer.send(topic, key=key, value=event).add_callback(
                    _on_success
                ).add_errback(_on_error)
            else:
                if send_event(producer, event, topic=topic, verbose=True):
                    stats["sent"] += 1
                else:
                    stats["errors"] += 1

            now = time.perf_counter()
            if benchmark and (now - last_report) >= 2.0:
                elapsed_so_far = max(now - start, 1e-6)
                print(
                    f"[benchmark] sent={stats['sent']} errors={stats['errors']} "
                    f"rate={stats['sent'] / elapsed_so_far:.1f} evt/s"
                )
                last_report = now
    except KeyboardInterrupt:
        print("\nInterrupted by user, flushing remaining messages...")
    finally:
        producer.flush()

    elapsed = max(time.perf_counter() - start, 1e-6)
    print(
        f"\nSummary | topic={topic} | sent={stats['sent']} | errors={stats['errors']} | "
        f"invalid_gen={stats['invalid']} | late_gen={stats['late']} | "
        f"elapsed={elapsed:.2f}s | avg_rate={stats['sent'] / elapsed:.1f} evt/s"
    )


def parse_args():
    parser = argparse.ArgumentParser(
        description="Kafka Producer pour Real-Time Smart SIEM (topic auth-logs)"
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=KAFKA_SERVER,
        help="Adresse du broker Kafka (Windows: localhost:9092, Docker: kafka:29092)",
    )
    parser.add_argument(
        "--topic",
        default=TOPIC_NAME,
        help="Topic Kafka cible (défaut: auth-logs)",
    )
    parser.add_argument(
        "--mode",
        choices=["demo", "benchmark", "scenario"],
        default="demo",
        help="Mode d'envoi: demo (faible débit), benchmark (haut débit), scenario",
    )
    parser.add_argument(
        "--scenario",
        choices=["all", *SCENARIOS.keys()],
        default="all",
        help="Scénario à envoyer en mode scenario",
    )
    parser.add_argument(
        "--rate",
        type=int,
        default=0,
        help="Débit cible (evt/s). Défaut: 2 en demo, 1000 en benchmark",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=0,
        help="Durée de simulation en secondes (0 = utiliser --count ou Ctrl+C)",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=0,
        help="Nombre total d'événements à envoyer (0 = illimité si duration=0)",
    )
    parser.add_argument(
        "--invalid-ratio",
        type=float,
        default=0.05,
        help="Ratio d'événements invalides (0.0 à 1.0)",
    )
    parser.add_argument(
        "--late-ratio",
        type=float,
        default=0.05,
        help="Ratio d'événements en retard (0.0 à 1.0)",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    is_benchmark = args.mode == "benchmark"
    rate = args.rate if args.rate > 0 else (1000 if is_benchmark else 2)
    duration = args.duration
    max_events = args.count

    if args.mode == "demo" and duration == 0 and max_events == 0:
        max_events = 20

    print(
        f"Starting Kafka Producer | mode={args.mode} | target={args.bootstrap_servers} | "
        f"topic={args.topic} | rate={rate} evt/s"
    )

    producer = create_producer(
        bootstrap_servers=args.bootstrap_servers,
        benchmark=is_benchmark,
    )
    try:
        if args.mode == "scenario":
            run_scenario(producer, args.scenario, topic=args.topic)
        else:
            run_stream(
                producer=producer,
                rate=rate,
                duration=duration,
                max_events=max_events,
                invalid_ratio=args.invalid_ratio,
                late_ratio=args.late_ratio,
                topic=args.topic,
                benchmark=is_benchmark,
            )
    finally:
        producer.close()


if __name__ == "__main__":
    main()
