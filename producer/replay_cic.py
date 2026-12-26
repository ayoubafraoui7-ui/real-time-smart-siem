"""
Replay du dataset CIC-IDS2017 sous forme de flux réseau JSON.

IMPORTANT:
Les données CIC-IDS2017 sont des flux réseau (CICFlowMeter) et ne doivent PAS
être confondues avec les journaux d'authentification synthétiques (`auth-logs`).
Ce script utilise un schéma distinct et envoie par défaut vers `network-flows`
(ou en sortie locale --dry-run).

Source officielle : https://www.unb.ca/cic/datasets/ids-2017.html
"""

import argparse
import csv
import json
import math
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path


def _utc_now():
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def _clean_number(raw_value):
    if raw_value is None:
        return None
    text = str(raw_value).strip()
    if text == "" or text.lower() in {"nan", "inf", "-inf", "infinity", "-infinity"}:
        return None
    try:
        number = float(text)
    except ValueError:
        return None
    if not math.isfinite(number):
        return None
    return int(number) if number.is_integer() and "." not in text else number


def normalize_row(raw_row):
    """Nettoie les espaces parasites présents dans les en-têtes CIC-IDS2017."""
    return {
        k.strip(): (v.strip() if isinstance(v, str) else v)
        for k, v in raw_row.items()
        if k is not None
    }


def row_to_flow_event(row):
    """Convertit une ligne CIC-IDS2017 en événement JSON distinct d'auth-logs."""
    label = row.get("Label", "UNKNOWN") or "UNKNOWN"
    return {
        "dataset": "CIC-IDS2017",
        "event_type": "NETWORK_FLOW",
        "flow_id": str(uuid.uuid4()),
        "replayed_at": _utc_now(),
        "destination_port": _clean_number(row.get("Destination Port")),
        "flow_duration": _clean_number(row.get("Flow Duration")),
        "total_fwd_packets": _clean_number(row.get("Total Fwd Packets")),
        "total_bwd_packets": _clean_number(row.get("Total Backward Packets")),
        "flow_bytes_per_s": _clean_number(row.get("Flow Bytes/s")),
        "flow_packets_per_s": _clean_number(row.get("Flow Packets/s")),
        "fwd_packet_length_mean": _clean_number(row.get("Fwd Packet Length Mean")),
        "bwd_packet_length_mean": _clean_number(row.get("Bwd Packet Length Mean")),
        "packet_length_mean": _clean_number(row.get("Packet Length Mean")),
        "syn_flag_count": _clean_number(row.get("SYN Flag Count")),
        "label": label,
        "is_attack": label.upper() != "BENIGN",
    }


def summarize_csv(csv_path):
    """Affiche les colonnes, le nombre de lignes et la répartition des labels."""
    labels = Counter()
    row_count = 0
    columns = []

    with open(csv_path, "r", encoding="utf-8", errors="replace", newline="") as fh:
        reader = csv.DictReader(fh)
        columns = [c.strip() for c in (reader.fieldnames or [])]
        for raw_row in reader:
            row = normalize_row(raw_row)
            labels[row.get("Label", "UNKNOWN")] += 1
            row_count += 1

    return {
        "file": str(csv_path),
        "rows": row_count,
        "column_count": len(columns),
        "columns": columns,
        "labels": dict(labels.most_common()),
    }


def create_sample_csv(csv_path, output_path, sample_size=1000):
    """Extrait un échantillon équilibré (normal + attaques) d'un CSV CIC-IDS2017."""
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with open(csv_path, "r", encoding="utf-8", errors="replace", newline="") as fh:
        reader = csv.DictReader(fh)
        fieldnames = [c.strip() for c in (reader.fieldnames or [])]
        benign_rows = []
        attack_rows = []
        half = max(sample_size // 2, 1)

        for raw_row in reader:
            row = normalize_row(raw_row)
            label = (row.get("Label") or "").upper()
            if label == "BENIGN":
                if len(benign_rows) < half:
                    benign_rows.append(row)
            else:
                if len(attack_rows) < half:
                    attack_rows.append(row)
            if len(benign_rows) >= half and len(attack_rows) >= half:
                break

    selected = benign_rows + attack_rows
    with output_path.open("w", encoding="utf-8", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(selected)

    return len(selected), len(benign_rows), len(attack_rows)


def replay_csv(csv_path, rate=10, max_events=20, dry_run=True, bootstrap_servers="localhost:9092", topic="network-flows"):
    producer = None
    if not dry_run:
        from kafka import KafkaProducer

        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda event: json.dumps(event).encode("utf-8"),
            key_serializer=lambda key: key.encode("utf-8"),
            retries=3,
        )

    sent = 0
    start = time.perf_counter()
    interval = (1.0 / rate) if rate and rate > 0 else 0.0

    try:
        with open(csv_path, "r", encoding="utf-8", errors="replace", newline="") as fh:
            reader = csv.DictReader(fh)
            for raw_row in reader:
                if max_events and sent >= max_events:
                    break
                event = row_to_flow_event(normalize_row(raw_row))
                if dry_run:
                    print(json.dumps(event))
                else:
                    key = str(event.get("destination_port") or "unknown")
                    producer.send(topic, key=key, value=event)
                sent += 1
                if interval > 0:
                    target = start + sent * interval
                    remaining = target - time.perf_counter()
                    if remaining > 0.0005:
                        time.sleep(remaining)
    finally:
        if producer is not None:
            producer.flush()
            producer.close()

    elapsed = max(time.perf_counter() - start, 1e-6)
    print(f"Replayed {sent} CIC-IDS2017 flow events in {elapsed:.2f}s ({sent / elapsed:.1f} evt/s)")


def parse_args():
    parser = argparse.ArgumentParser(
        description="Analyse et replay du dataset CIC-IDS2017 (schéma réseau distinct)"
    )
    parser.add_argument(
        "--input",
        required=True,
        help="Chemin vers un fichier CSV CIC-IDS2017",
    )
    parser.add_argument(
        "--summarize",
        action="store_true",
        help="Afficher la structure, les colonnes et la répartition des labels",
    )
    parser.add_argument(
        "--sample-out",
        default="",
        help="Créer un échantillon CSV équilibré vers ce chemin",
    )
    parser.add_argument(
        "--sample-size",
        type=int,
        default=1000,
        help="Taille cible de l'échantillon (défaut: 1000)",
    )
    parser.add_argument(
        "--rate",
        type=int,
        default=10,
        help="Débit de replay en événements/seconde",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=20,
        help="Nombre d'événements à rejouer (0 = tout le fichier)",
    )
    parser.add_argument(
        "--send-kafka",
        action="store_true",
        help="Envoyer vers Kafka au lieu d'afficher sur stdout (dry-run par défaut)",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
        help="Broker Kafka cible",
    )
    parser.add_argument(
        "--topic",
        default="network-flows",
        help="Topic Kafka dédié aux flux CIC-IDS2017 (différent de auth-logs)",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    csv_path = Path(args.input)
    if not csv_path.exists():
        raise FileNotFoundError(f"Fichier introuvable : {csv_path}")

    if args.summarize:
        summary = summarize_csv(csv_path)
        print(json.dumps(summary, indent=2, ensure_ascii=False))
        return

    if args.sample_out:
        total, benign, attack = create_sample_csv(
            csv_path, args.sample_out, sample_size=args.sample_size
        )
        print(
            f"Sample saved to {args.sample_out} | total={total} | benign={benign} | attack={attack}"
        )
        return

    replay_csv(
        csv_path=csv_path,
        rate=args.rate,
        max_events=args.count,
        dry_run=not args.send_kafka,
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
    )


if __name__ == "__main__":
    main()
