# Exposé — Partie 1 : Collecte des données, ingestion et infrastructure

**Projet 6 : Real-Time Smart SIEM**  
**Module : Temps réel — Pr. Hafsa OUCHRA (2026–2027)**  
**Membre 1 : Infrastructure, Kafka, génération des logs et préparation CIC-IDS2017**

---

## 1. Introduction aux SIEM

Un **SIEM** (*Security Information and Event Management*) est une plateforme centralisée qui :

1. **Collecte** des journaux (*logs*) provenant de multiples sources (systèmes, réseaux, applications, authentification).
2. **Normalise et enrichit** les événements dans un format commun exploitable.
3. **Analyse en temps réel** les flux pour détecter des comportements suspects (*brute force*, *password spraying*, accès anormaux).
4. **Alerte et conserve** des métriques pour l'audit et la réponse aux incidents.

Dans notre mini-SIEM temps réel, l'objectif est de **réduire la latence de détection** (de l'ordre de quelques secondes au lieu d'un traitement batch quotidien) grâce à une architecture orientée événements (*event-driven*) basée sur **Apache Kafka** et **Apache Flink**.

---

## 2. Sources de données et journaux de connexion

| Source | Type | Rôle dans le projet |
|---|---|---|
| **Logs synthétiques (`auth-logs`)** | Événements d'authentification JSON | Source principale du mini-SIEM (temps réel, scénarios contrôlés) |
| **CIC-IDS2017** | Flux réseau étiquetés (CICFlowMeter CSV) | Expérimentation complémentaire avec **schéma distinct** |

### Contrat de données JSON (`auth-logs`)

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "timestamp": "2026-12-25T21:30:05.123Z",
  "produced_at": "2026-12-25T21:30:05.150Z",
  "source_ip": "192.168.1.25",
  "username": "admin",
  "status": "FAILED",
  "service": "SSH"
}
```

- **`event_id`** : identifiant unique (UUID v4) permettant la traçabilité et la déduplication.
- **`timestamp`** : instant de l'événement (*event time*, UTC ISO 8601 avec millisecondes).
- **`produced_at`** : instant d'émission vers Kafka (permet de mesurer la **latence d'ingestion** et de simuler les **late events**).
- **`source_ip`** : adresse IP source, utilisée comme **clé Kafka** pour garantir l'ordre des événements par IP dans une même partition.
- **`username`**, **`status`** (`SUCCESS` / `FAILED`), **`service`** (`SSH` / `WEB` / `FTP` / `VPN`).

---

## 3. Architecture globale du mini-SIEM

```mermaid
flowchart LR
    GEN["Python 3.11\nlog_generator.py + scenarios.py"] --> PROD["kafka_producer.py\n(clé = source_ip)"]
    CIC["Dataset CIC-IDS2017\nreplay_cic.py (schéma distinct)"] -.->|"expérimentation\ncomplémentaire"| FLOWS[("Topic: network-flows")]
    PROD -->|"localhost:9092"| KAFKA["Apache Kafka 3.9.0\n(Mode KRaft, 1 broker)"]

    subgraph TOPICS["Topics Kafka (RF = 1)"]
        T1[("auth-logs\n(3 partitions)")]
        T2[("security-alerts\n(3 partitions)")]
        T3[("security-metrics\n(1 partition)")]
        T4[("invalid-logs\n(1 partition)")]
    end

    KAFKA --- T1
    T1 -->|"kafka:29092"| FLINK["Apache Flink / PyFlink 1.20.1\nJobManager (:8081) + TaskManager (4 slots)\nKafka Connector 3.3.0-1.20"]
    FLINK --> T2
    FLINK --> T3
    FLINK --> T4
```

### Choix techniques communs (intégration Membre 1 ↔ Membre 2)

| Composant | Version | Justification |
|---|---|---|
| Python | `3.11` | Compatibilité officielle et stable avec PyFlink `1.20.1` |
| Apache Kafka | `3.9.0` (KRaft) | Suppression de ZooKeeper, déploiement plus léger et moderne |
| Apache Flink / PyFlink | `1.20.1` | Traitement *stream* à faible latence, fenêtres temporelles et gestion des *watermarks* |
| Flink Kafka Connector | `3.3.0-1.20` | JAR *shaded* compatible Flink `1.20.x` (`flink-sql-connector-kafka`) |
| Java | `17` | Runtime requis par Flink `1.20.1` |
| Docker Compose | v2 | Environnement reproductible, réseau `siem-net` et volumes persistants |

---

## 4. Principes du traitement des flux (*Stream Processing*)

Contrairement au traitement **batch** (données bornées traitées par lots différés), le **stream processing** traite un flux continu et **non borné** (*unbounded stream*) événement par événement :

- **Faible latence** : détection immédiate d'une attaque en cours.
- ***Event Time* vs *Processing Time*** : l'analyse repose sur `timestamp` (heure réelle de l'événement) et non uniquement sur l'heure d'arrivée dans Flink.
- ***Watermarks* et événements en retard (*late events*)** : Flink gère les retards réseau grâce aux *watermarks* (testés avec notre scénario `late_events`).
- **Fenêtres temporelles** : *tumbling* / *sliding windows* pour compter les échecs par IP ou par compte (ex. 5 échecs SSH en 60 s).
- **Tolérance aux pannes** : *checkpoints* et *savepoints* stockés dans des volumes Docker persistants.

---

## 5. Architecture Apache Kafka (mode KRaft)

Historiquement, Kafka s'appuyait sur **ZooKeeper** pour gérer les métadonnées du cluster. Depuis Kafka 3.x (mode **KRaft**, *Kafka Raft*), le contrôleur est intégré directement à Kafka :

- Un seul conteneur peut jouer les rôles combinés `broker,controller` pour l'environnement local.
- **Double listener** indispensable sous Docker :
  - `PLAINTEXT_HOST://localhost:9092` : accès depuis Windows (Producer Python local).
  - `PLAINTEXT://kafka:29092` : communication interne entre conteneurs Docker (Flink ↔ Kafka).
- **Persistance** : `KAFKA_LOG_DIRS=/var/lib/kafka/data` monté sur un volume Docker nommé (`kafka_data`).

---

## 6. Topics, partitions et offsets

| Topic | Partitions | Facteur de réplication | Rôle |
|---|---|---|---|
| `auth-logs` | **3** | 1 | Ingestion parallèle des logs d'authentification |
| `security-alerts` | **3** | 1 | Alertes temps réel produites par Flink |
| `security-metrics` | **1** | 1 | Agrégations globales / métriques temporelles |
| `invalid-logs` | **1** | 1 | *Dead-letter queue* pour les événements malformés |

- **Partition** : unité de parallélisme et d'ordonnancement. L'ordre des messages est **garanti au sein d'une même partition**.
- **Clé Kafka (`source_ip`)** : Kafka applique un hachage déterministe sur la clé ; toutes les tentatives de connexion provenant d'une même IP arrivent donc dans la **même partition** et dans l'ordre.
- **Offset** : position séquentielle et immuable d'un message dans sa partition. Chaque groupe de consommateurs (ex. Flink) suit son propre offset pour pouvoir reprendre ou rejouer le flux.
- **Facteur de réplication = 1** : adapté au déploiement local à un seul broker (en production, on utilise typiquement RF = 3).

---

## 7. Ingestion et scalabilité

Notre Producer (`producer/kafka_producer.py`) propose deux modes complémentaires :

1. **Mode démonstration (`demo` / `scenario`)** :
   - Faible débit (ex. 2 evt/s), envoi synchrone (`acks="all"`), affichage détaillé (`topic`, `partition`, `offset`, `key`).
   - Permet de déclencher individuellement les 8 scénarios (`normal`, `occasional_failure`, `brute_force`, `multiple_accounts`, `multiple_ips`, `success_after_failures`, `late_events`, `invalid_logs`).
2. **Mode benchmark (`benchmark`)** :
   - Envoi asynchrone avec *callbacks*, `batch_size=65536`, `linger_ms=20`, `acks=1`.
   - Débit configurable : **100**, **1 000**, **5 000** et **10 000** événements/seconde.

**Leviers de scalabilité horizontale :**
- Augmenter le nombre de partitions d'`auth-logs` (au-delà de 3) et ajouter des brokers Kafka.
- Augmenter `taskmanager.numberOfTaskSlots` ou ajouter des réplicas de `taskmanager` Flink.
- Paralléliser plusieurs instances du Producer.

---

## 8. Présentation des datasets

### Logs synthétiques (source principale)
- Contrôle total sur les scénarios de sécurité (normal, *brute force*, *password spraying*, attaque distribuée multi-IP, succès après échecs, logs invalides, événements en retard).
- Aucune attaque réelle n'est effectuée.
- Respect strict du contrat JSON partagé avec le Membre 2.

### Dataset CIC-IDS2017 (expérimentation complémentaire)
- Source officielle : Canadian Institute for Cybersecurity — University of New Brunswick (`https://www.unb.ca/cic/datasets/ids-2017.html`).
- Contient des **flux réseau** (générés par CICFlowMeter, ~80 colonnes numériques : `Destination Port`, `Flow Duration`, `Total Fwd Packets`, `Flow Bytes/s`, `Flow Packets/s`, `Label`, etc.).
- Trafic normal (`BENIGN`) et attaques (`FTP-Patator`, `SSH-Patator`, `DoS Hulk`, `DoS GoldenEye`, `DoS slowloris`, `DoS Slowhttptest`, `Heartbleed`, `Web Attack`, `Infiltration`, `Bot`, `PortScan`, `DDoS`).
- **Point clé :** CIC-IDS2017 ne représente pas des journaux d'authentification ; il est rejoué avec un **schéma JSON distinct** via `producer/replay_cic.py` (nettoyage des espaces d'en-tête, gestion des valeurs `NaN`/`inf`, échantillonnage équilibré).

---

## 9. Points clés à retenir pour l'exposé (résumé)

1. L'infrastructure est **100 % conteneurisée** et reproductible (`docker compose up -d --build`).
2. Le **contrat de données JSON** et la **clé `source_ip`** garantissent une intégration sans friction avec la Partie 2 (Flink).
3. Les **8 scénarios** couvrent aussi bien les attaques simulées que les cas limites temps réel (*invalid logs* et *late events*).
4. Le pipeline est conçu pour passer du **mode démo** au **mode benchmark** jusqu'à plusieurs milliers d'événements/seconde.
