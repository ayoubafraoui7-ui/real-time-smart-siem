import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

try:
    from scenarios import (
        SCENARIOS,
        SERVICES,
        USERNAMES,
        current_timestamp,
        get_all_scenario_events,
        invalid_logs,
        late_events,
    )
except ImportError:  # pragma: no cover - supports package import producer.log_generator
    from producer.scenarios import (
        SCENARIOS,
        SERVICES,
        USERNAMES,
        current_timestamp,
        get_all_scenario_events,
        invalid_logs,
        late_events,
    )


def generate_event(failure_ratio=0.3):
    """Génère un événement synthétique valide conforme au contrat JSON commun."""
    event_timestamp = current_timestamp()
    status = "FAILED" if random.random() < failure_ratio else "SUCCESS"

    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": event_timestamp,
        "produced_at": current_timestamp(),
        "source_ip": f"192.168.1.{random.randint(1, 254)}",
        "username": random.choice(USERNAMES),
        "status": status,
        "service": random.choice(SERVICES),
    }


def generate_mixed_event(invalid_ratio=0.05, late_ratio=0.05, failure_ratio=0.3):
    """Génère un événement normal, invalide ou en retard selon les ratios configurés."""
    roll = random.random()
    if roll < invalid_ratio:
        return random.choice(invalid_logs()), "invalid"
    if roll < invalid_ratio + late_ratio:
        return late_events(count=1, delay_seconds=random.randint(60, 300))[0], "late"
    return generate_event(failure_ratio=failure_ratio), "normal"


def generate_batch(count, invalid_ratio=0.0, late_ratio=0.0, failure_ratio=0.3):
    """Génère une liste de `count` événements."""
    return [
        generate_mixed_event(
            invalid_ratio=invalid_ratio,
            late_ratio=late_ratio,
            failure_ratio=failure_ratio,
        )[0]
        for _ in range(count)
    ]


def event_stream(
    rate=10,
    duration=0,
    max_events=0,
    invalid_ratio=0.05,
    late_ratio=0.05,
    failure_ratio=0.3,
):
    """
    Génère un flux d'événements à un débit configurable (events/sec).

    - rate: débit cible (ex: 100, 1000, 5000, 10000 eps). 0 = sans limite.
    - duration: durée en secondes (0 = illimité tant que max_events == 0).
    - max_events: nombre maximum d'événements (0 = illimité).
    """
    start = time.perf_counter()
    sent = 0
    interval = (1.0 / rate) if rate and rate > 0 else 0.0

    while True:
        if max_events and sent >= max_events:
            break
        if duration and (time.perf_counter() - start) >= duration:
            break

        event, kind = generate_mixed_event(
            invalid_ratio=invalid_ratio,
            late_ratio=late_ratio,
            failure_ratio=failure_ratio,
        )
        yield event, kind
        sent += 1

        if interval > 0:
            target_time = start + sent * interval
            remaining = target_time - time.perf_counter()
            if remaining > 0.0005:
                time.sleep(remaining)


def parse_args():
    parser = argparse.ArgumentParser(
        description="Générateur de logs synthétiques pour Real-Time Smart SIEM"
    )
    parser.add_argument(
        "--mode",
        choices=["stream", "scenario"],
        default="stream",
        help="Mode d'exécution: flux continu (stream) ou scénario spécifique",
    )
    parser.add_argument(
        "--scenario",
        choices=["all", *SCENARIOS.keys()],
        default="all",
        help="Scénario à générer en mode scenario",
    )
    parser.add_argument(
        "--rate",
        type=int,
        default=10,
        help="Débit cible en événements/seconde (ex: 100, 1000, 5000, 10000)",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=0,
        help="Durée en secondes (0 = illimité)",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=10,
        help="Nombre d'événements à générer (0 = illimité)",
    )
    parser.add_argument(
        "--invalid-ratio",
        type=float,
        default=0.05,
        help="Proportion d'événements invalides (0.0 à 1.0)",
    )
    parser.add_argument(
        "--late-ratio",
        type=float,
        default=0.05,
        help="Proportion d'événements arrivant en retard (0.0 à 1.0)",
    )
    parser.add_argument(
        "--output",
        type=str,
        default="",
        help="Chemin optionnel d'export JSONL (ex: data/synthetic/sample.jsonl)",
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Ne pas afficher chaque événement sur stdout",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    out_file = None
    if args.output:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_file = out_path.open("w", encoding="utf-8")

    count = 0
    invalid_count = 0
    late_count = 0
    start = time.perf_counter()

    try:
        if args.mode == "scenario":
            events = (
                get_all_scenario_events()
                if args.scenario == "all"
                else SCENARIOS[args.scenario]()
            )
            for event in events:
                line = json.dumps(event)
                if out_file:
                    out_file.write(line + "\n")
                if not args.quiet:
                    print(line)
                count += 1
        else:
            for event, kind in event_stream(
                rate=args.rate,
                duration=args.duration,
                max_events=args.count,
                invalid_ratio=args.invalid_ratio,
                late_ratio=args.late_ratio,
            ):
                line = json.dumps(event)
                if out_file:
                    out_file.write(line + "\n")
                if not args.quiet:
                    print(line)
                count += 1
                if kind == "invalid":
                    invalid_count += 1
                elif kind == "late":
                    late_count += 1
    except KeyboardInterrupt:
        pass
    finally:
        if out_file:
            out_file.close()

    elapsed = max(time.perf_counter() - start, 1e-6)
    print(
        f"Generated {count} events in {elapsed:.2f}s "
        f"({count / elapsed:.1f} evt/s) | invalid={invalid_count} | late={late_count}"
    )


if __name__ == "__main__":
    main()
