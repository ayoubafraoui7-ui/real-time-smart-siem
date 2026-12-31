# Real-Time Smart SIEM — Collecte, ingestion et traitement Flink

**Module :** Temps réel — Pr. Hafsa OUCHRA (2026–2027)  
**Rôle :** Infrastructure Docker (Kafka KRaft + Flink/PyFlink), topics Kafka, générateur de logs synthétiques, Kafka Producer, étude/replay CIC-IDS2017 et tests de validation.

## Partie 2 — Traitement temps réel

[Installation, lancement et test commun](docs/membre2.md) · [Soutenance](docs/SOUTENANCE.md) · [Sorties pour le dashboard](docs/INTEGRATION_DASHBOARD.md)

## Versions & Choix techniques communs

| Composant | Version | Notes |
|---|---|---|
| Python | `3.11` | Utiliser `.venv311` sous Windows et Python 3.11 dans Flink |
| Apache Kafka | `3.9.1` | Mode **KRaft** (sans ZooKeeper), broker unique |
| Apache Flink & PyFlink | `1.20.1` | Image custom `siem-flink:1.20.1-py311` |
| Flink Kafka Connector | `3.3.0-1.20` | `flink-sql-connector-kafka-3.3.0-1.20.jar` |
| Java | `17` | Dans les conteneurs Flink (`apache/flink:1.20.1-java17`) |
| Docker Compose | v2 | Réseau bridge `siem-net` + volumes persistants |

**Adresses Kafka :**
- Depuis Windows (hôte) : `localhost:9092`
- Entre conteneurs Docker : `kafka:29092`

## Topics Kafka (Facteur de réplication = 1)

| Topic | Partitions | Rôle |
|---|---|---|
| `auth-logs` | 3 | Logs d'authentification entrants (clé = `source_ip`) |
| `security-prealerts` | 3 | Préalertes IP provisoires |
| `security-alerts` | 3 | Alertes générées par Flink |
| `security-metrics` | 1 | Statistiques calculées par Flink |
| `invalid-logs` | 1 | Événements invalides |

## Contrat de données JSON (`auth-logs`)

```json
{
  "event_id": "UUID",
  "timestamp": "2026-12-25T21:30:05.123Z",
  "produced_at": "2026-12-25T21:30:05.150Z",
  "source_ip": "192.168.1.25",
  "username": "admin",
  "status": "FAILED",
  "service": "SSH"
}
```

- Timestamps en **UTC ISO 8601 avec millisecondes** (`Z`).
- `status` : `SUCCESS` ou `FAILED`.
- `service` : `SSH`, `WEB`, `FTP` ou `VPN`.
- Clé Kafka : `source_ip` (ou `None` si absente dans un log invalide de test).

## Structure du projet

```text
real-time-smart-siem/
├── docker-compose.yml
├── .env.example
├── .gitignore
├── .gitattributes
├── README.md
├── flink/
│   ├── Dockerfile
│   └── jobs/
├── scripts/
│   ├── init_topics.sh
│   ├── init_topics.ps1
│   └── test_e2e.ps1
├── docs/
│   ├── expose_partie1.md
│   └── handoff_membre2.md
├── data/
│   ├── synthetic/
│   └── cic-ids2017/
│       └── README.md
├── producer/
│   ├── log_generator.py
│   ├── kafka_producer.py
│   ├── smoke_consumer.py
│   ├── scenarios.py
│   ├── validator.py
│   ├── test_generator.py
│   ├── replay_cic.py
│   └── requirements.txt
└── tests/
    └── test_producer.py
```

## Démarrage rapide

### 1. Préparer l'environnement Python 3.11

```powershell
# Créer ou utiliser .venv311
.\.venv311\Scripts\Activate.ps1
pip install -r producer\requirements.txt
```

### 2. Démarrer l'infrastructure Docker

```powershell
copy .env.example .env
docker compose up -d --build
docker compose ps
```

- Interface Flink : http://localhost:8081
- Les 5 topics sont créés automatiquement par le service `kafka-init`.

Vérifier / recréer les topics manuellement :

```powershell
.\scripts\init_topics.ps1
```

### 3. Lancer le Kafka Producer

**Mode démonstration (faible débit) :**
```powershell
.\.venv311\Scripts\python.exe producer\kafka_producer.py --mode demo --rate 2 --count 20
```

**Mode scénario (tous les scénarios ou un seul) :**
```powershell
.\.venv311\Scripts\python.exe producer\kafka_producer.py --mode scenario --scenario all
.\.venv311\Scripts\python.exe producer\kafka_producer.py --mode scenario --scenario brute_force
```

Scénarios disponibles : `normal`, `occasional_failure`, `brute_force`, `multiple_accounts`, `multiple_ips`, `success_after_failures`, `late_events`, `invalid_logs`, `all`.

**Mode benchmark (100 / 1 000 / 5 000 / 10 000 evt/s) :**
```powershell
.\.venv311\Scripts\python.exe producer\kafka_producer.py --mode benchmark --rate 1000 --duration 10
```

### 4. Consommer les messages depuis `auth-logs`

```powershell
docker exec -it siem-kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server kafka:29092 `
  --topic auth-logs `
  --from-beginning `
  --property print.key=true `
  --property print.partition=true
```

### 5. Lancer les tests automatisés

```powershell
.\.venv311\Scripts\python.exe -m unittest discover -s tests -v
```

### 6. CIC-IDS2017 (expérimentation complémentaire)

Voir [data/cic-ids2017/README.md](data/cic-ids2017/README.md) pour analyser, échantillonner et rejouer les flux réseau CIC-IDS2017 avec `producer/replay_cic.py`.

### 7. Tester la persistance après redémarrage

```powershell
docker compose restart kafka
docker exec siem-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe
```

### 8. Résultats de tests & benchmarks mesurés (28/12/2026)

- **Tests unitaires** (`python -m unittest discover -s tests -v`) : **16/16 OK**.
- **Scénarios bout-en-bout (`kafka_producer.py` → `auth-logs` → `smoke_consumer.py`)** : Au commit e10cbca avant alignement du seuil, **32/32 envoyés et relus**, `errors=0` (`valid=28`, `invalid=4`).
- **Persistance Kafka** : topics et offsets conservés après redémarrage du conteneur `siem-kafka`.

| Cible | Générateur seul (`log_generator.py`) | Producer live Kafka (`kafka-python`, 3s) | Erreurs |
|---|---|---|---|
| `100 evt/s` | `100.0 evt/s` | **`99.7 evt/s`** (300 msgs) | 0 |
| `1 000 evt/s` | `999.8 evt/s` | **`977.6 evt/s`** (3 000 msgs) | 0 |
| `5 000 evt/s` | `4 999.3 evt/s` | **`1 305.4 evt/s`** (3 979 msgs) | 0 |
| `10 000 evt/s` | `10 001.9 evt/s` | **`1 250.4 evt/s`** (3 822 msgs) | 0 |

*(Le plafond autour de ~1 300 evt/s est dû au client `kafka-python` mono-thread sous Windows ; la parallélisation de plusieurs producers ou `confluent-kafka` permet de monter plus haut.)*

### 9. Documentation complémentaire

- [Guide de passation Membre 1 → Membre 2](docs/handoff_membre2.md)
- [Support théorique de l'exposé (Partie 1)](docs/expose_partie1.md)
- Validation automatique complète (une fois Docker démarré) : `.\scripts\test_e2e.ps1`
