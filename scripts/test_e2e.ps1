# Validation end-to-end de la Partie 1 (à exécuter une fois Docker Desktop démarré)
# Couvre l'Étape 7 du Guide 1 : conteneurs, Flink UI, topics, producer, consumer, persistance.

$ErrorActionPreference = "Stop"
$Python = ".\.venv311\Scripts\python.exe"

Write-Host "=== 1. Etat des conteneurs Docker ===" -ForegroundColor Cyan
docker compose ps

Write-Host "`n=== 2. Accessibilite de Flink UI (http://localhost:8081/overview) ===" -ForegroundColor Cyan
$flink = Invoke-RestMethod -Uri "http://localhost:8081/overview" -TimeoutSec 10
$flink | Format-List

Write-Host "`n=== 3. Verification des 5 topics Kafka ===" -ForegroundColor Cyan
docker exec siem-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe

Write-Host "`n=== 4. Envoi des scenarios vers auth-logs ===" -ForegroundColor Cyan
& $Python producer\kafka_producer.py --mode scenario --scenario all

Write-Host "`n=== 5. Consommation et validation JSON depuis auth-logs ===" -ForegroundColor Cyan
& $Python producer\smoke_consumer.py --topic auth-logs --max-messages 15

Write-Host "`n=== 6. Verification version Python 3.11 + PyFlink + Kafka Connector dans Flink ===" -ForegroundColor Cyan
docker exec siem-flink-jobmanager python3 --version
docker exec siem-flink-jobmanager python3 -c "import importlib.metadata; print('PyFlink:', importlib.metadata.version('apache-flink'))"
docker exec siem-flink-jobmanager ls -lh /opt/flink/lib/flink-sql-connector-kafka-3.3.0-1.20.jar

Write-Host "`n=== 7. Test de persistance (redemarrage Kafka) ===" -ForegroundColor Cyan
docker compose restart kafka
Start-Sleep -Seconds 8
docker exec siem-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
Write-Host "`n=== VALIDATION TERMINEE ===" -ForegroundColor Green
