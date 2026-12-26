import argparse
import json
import os
from kafka import KafkaConsumer

try:
    from validator import validate_event
except ImportError:  # pragma: no cover
    from producer.validator import validate_event


def main():
    parser = argparse.ArgumentParser(
        description="Consommateur de vérification rapide pour les topics SIEM"
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Broker Kafka (Windows: localhost:9092)",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("TOPIC_AUTH_LOGS", "auth-logs"),
        help="Topic à consommer (défaut: auth-logs)",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=10,
        help="Nombre max de messages à lire avant de quitter (0 = illimité)",
    )
    parser.add_argument(
        "--timeout-ms",
        type=int,
        default=10000,
        help="Timeout d'attente en millisecondes",
    )
    parser.add_argument(
        "--from-beginning",
        action="store_true",
        default=True,
        help="Lire depuis le début du topic (earliest)",
    )
    parser.add_argument(
        "--group-id",
        default="siem-smoke-consumer",
        help="ID du consumer group",
    )
    args = parser.parse_args()

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap_servers,
        auto_offset_reset="earliest" if args.from_beginning else "latest",
        enable_auto_commit=False,
        consumer_timeout_ms=args.timeout_ms,
        group_id=args.group_id,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    count = 0
    valid_count = 0
    invalid_count = 0

    try:
        for msg in consumer:
            count += 1
            is_valid, errors = validate_event(msg.value)
            if is_valid:
                valid_count += 1
            else:
                invalid_count += 1

            status_tag = "VALID" if is_valid else f"INVALID({'; '.join(errors)})"
            print(
                f"[{count}] p={msg.partition} off={msg.offset} key={msg.key} "
                f"{status_tag} | {json.dumps(msg.value)}"
            )
            if args.max_messages and count >= args.max_messages:
                break
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

    print(
        f"\nConsumed {count} messages from '{args.topic}' "
        f"(valid={valid_count}, invalid={invalid_count})"
    )


if __name__ == "__main__":
    main()
