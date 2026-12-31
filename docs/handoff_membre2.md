# Guide de passation — Membre 1 → Membre 2

Ce guide vérifie toutes les conditions de validation avant de transmettre le dépôt au **Membre 2** (Partie 2 : traitement Apache Flink / PyFlink).

## 1. Cloner le dépôt et préparer Python 3.11

```powershell
git clone https://github.com/ayoubafraoui7-ui/real-time-smart-siem.git
cd real-time-smart-siem
py -3.11 -m venv .venv311
.\.venv311\Scripts\Activate.ps1
pip install -r producer\requirements.txt
copy .env.example .env
```

## 2. Démarrer l'infrastructure Docker

```powershell
docker compose up -d --build
docker compose ps
```

- **Kafka (3.9.1 KRaft, depuis Windows)** : `localhost:9092`
- **Kafka (depuis un conteneur Flink)** : `kafka:29092`
- **Flink Web UI** : http://localhost:8081
- **Topics créés automatiquement par `kafka-init`** :
  - `auth-logs` (3 partitions, RF=1)
  - `security-prealerts` (3 partitions, RF=1)
  - `security-alerts` (3 partitions, RF=1)
  - `security-metrics` (1 partition, RF=1)
  - `invalid-logs` (1 partition, RF=1)

## 3. Lancer le générateur / producer

```powershell
# Mode démo (faible débit)
.\.venv311\Scripts\python.exe producer\kafka_producer.py --mode demo --rate 2 --count 20

# Tous les scénarios (normal, brute_force, multiple_accounts, multiple_ips,
# success_after_failures, late_events, invalid_logs)
.\.venv311\Scripts\python.exe producer\kafka_producer.py --mode scenario --scenario all

# Un scénario précis
.\.venv311\Scripts\python.exe producer\kafka_producer.py --mode scenario --scenario brute_force

# Modifier le débit (benchmark : 100 / 1000 / 5000 / 10000 evt/s)
.\.venv311\Scripts\python.exe producer\kafka_producer.py --mode benchmark --rate 1000 --duration 10
```

## 4. Consommer `auth-logs`

**Option A — Script Python (depuis Windows) :**
```powershell
.\.venv311\Scripts\python.exe producer\smoke_consumer.py --topic auth-logs --max-messages 10
```

**Option B — Console consumer Kafka (depuis Docker) :**
```powershell
docker exec -it siem-kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server kafka:29092 `
  --topic auth-logs `
  --from-beginning `
  --max-messages 10 `
  --property print.key=true `
  --property print.partition=true
```

## 5. Champs JSON garantis (`auth-logs`)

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

> Les logs du scénario `invalid_logs` sont **volontairement invalides** (statut `UNKNOWN`, champ `service` manquant, champ `source_ip` manquant, timestamp invalide) afin de tester le routage vers `invalid-logs` dans Flink.

## 6. Environnement PyFlink prêt dans Docker

Les conteneurs `siem-flink-jobmanager` et `siem-flink-taskmanager` incluent :
- `apache/flink:1.20.1-java17`
- **Python 3.11** (`PYFLINK_PYTHON=/usr/bin/python3.11`)
- **`apache-flink==1.20.1`**
- **`/opt/flink/lib/flink-sql-connector-kafka-3.3.0-1.20.jar`**
- Volume partagé `./flink/jobs` → `/opt/flink/usrlib` pour soumettre vos jobs PyFlink.

Exemple de soumission d'un job :
```powershell
docker exec -it siem-flink-jobmanager flink run -py /opt/flink/usrlib/mon_job.py
```

[Lancer le pipeline intégré](membre2.md)

## 7. Script de validation complète (après `docker compose up -d --build`)

```powershell
.\scripts\test_e2e.ps1
```
