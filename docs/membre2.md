# Partie 2 — Traitement PyFlink

Le producteur du membre 1 écrit dans `auth-logs` avec l’IP comme clé. Le job `flink/siem_pipeline.py` valide chaque journal, sépare les rejets et affecte un temps événementiel par partition. Les préalertes et les décisions finales ont des usages différents.

| Sortie | Rôle |
|---|---|
| security-prealerts | Seuils IP de 3, 5 et 20 échecs dès leur observation, clé de déduplication prealert_id |
| security-alerts | Six règles exactes sur fenêtres de 60 s glissantes de 10 s, délai de répétition de 60 s, clé alert_id |
| security-metrics | Compteurs exacts, Count-Min Sketch, HyperLogLog et Space-Saving |
| invalid-logs | Message d’origine et motif du rejet |

Le watermark tolère 5 s de désordre. L’inactivité d’une partition après 15 s ne fait pas progresser à elle seule le temps de l’ensemble du flux. Une donnée valide peut être trop tardive pour toutes ses fenêtres. Les sorties Kafka restent AT_LEAST_ONCE. Ne pas ajouter les préalertes au total des alertes. Voir les [champs d’entrée](INTEGRATION_INGESTION.md) et le [guide dashboard](INTEGRATION_DASHBOARD.md).

## Démarrage sur le Compose commun

Dans PowerShell à la racine du dépôt, utiliser Python 3.11 et les valeurs par défaut de .env.example. Préserver tout .env existant. Ne pas démarrer une seconde pile si les noms des conteneurs ou les ports 9092 et 8081 sont déjà occupés. Les scripts de test ciblent les adresses et topics par défaut.

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
if (!(Test-Path .venv311)) { py -3.11 -m venv .venv311 }
$py = ".\.venv311\Scripts\python.exe"
& $py -m pip install -r requirements.txt
& $py -m pytest -q
New-Item -ItemType Directory -Force results,savepoints | Out-Null
docker compose config -q
docker compose up -d --build
docker compose ps -a
docker compose logs kafka-init
docker compose exec -T jobmanager flink list
```

Attendre la création des cinq topics, un TaskManager enregistré et au moins deux slots libres. Soumettre une seule fois sur une installation neuve. La première lecture démarre au début des partitions. Sur un cluster existant, vérifier les jobs et reprendre depuis un savepoint compatible avec `-s` juste avant `-py`. Ne pas relire l’historique par inadvertance.

```powershell
docker compose exec -T -e SIEM_WINDOWS=buffered -e SIEM_EARLY=1 -e SIEM_AUDIT=1 jobmanager flink run -d -py /opt/siem/flink/siem_pipeline.py -pyexec /usr/bin/python3.11 -pyclientexec /usr/bin/python3.11
```

Les deux conteneurs voient le paquet Python dans /opt/siem/flink, les audits dans /opt/siem/results et les sauvegardes de démonstration dans /opt/siem/savepoints. Les volumes de checkpoints et savepoints du membre 1 restent en place. Les fichiers d’audit grandissent pendant les mesures. Désactiver SIEM_AUDIT hors essais si les traces individuelles ne sont pas requises.

## Vérification des deux parties

Attendre un checkpoint complet sur [Flink](http://localhost:8081). Sur un cluster de test sans autre producteur, attendre la fermeture des anciennes fenêtres ou laisser une minute sans trafic avant de lancer le contrôle. Le script utilise le producteur commun, vérifie les valeurs et clés Kafka et envoie des messages de progression du temps. Il ne redémarre aucun service.

```powershell
& $py scripts/check_pipeline.py
```

Le lot contrôlé contient 40 messages dont 4 invalides, 35 échecs et un succès. Les trois règles anticipées et les six règles définitives doivent apparaître. Ce lot diffère du mode `--scenario all`, désormais composé de 34 messages depuis le passage à cinq échecs avant un succès. Le script historique test_e2e.ps1 redémarre Kafka et ne doit pas servir au contrôle courant.

## Mesures et démonstration

Les essais du membre 2 sur Kafka 3.9.0, Flink 1.20.2 et deux slots donnent 150 événements/s sur deux paliers de cinq minutes. À 175 le P95 des préalertes atteint 7,77 s, à 200 la protection interrompt le test après 128 s. Ces mesures et le contrôle de 40 messages sur le poste de développement doivent être reconfirmés sur le Compose partagé Kafka 3.9.1 / Flink 1.20.1. Le test de reprise sur une ancienne capture est ignoré si elle est absente. Les journaux bruts, snapshots et bases locales sont exclus du dépôt.

[Mesures agrégées](dual_capacity.csv) · [Démonstration en direct et graphiques](SOUTENANCE.md)
