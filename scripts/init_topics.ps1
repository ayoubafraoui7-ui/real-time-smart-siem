# Initialize and verify the 5 SIEM Kafka topics (replication factor = 1)
$Container = "siem-kafka"
$Bootstrap = "kafka:29092"

$Topics = @(
    @{ Name = "auth-logs";        Partitions = 3 },
    @{ Name = "security-prealerts"; Partitions = 3 },
    @{ Name = "security-alerts";  Partitions = 3 },
    @{ Name = "security-metrics"; Partitions = 1 },
    @{ Name = "invalid-logs";     Partitions = 1 }
)

foreach ($t in $Topics) {
    Write-Host "Creating topic '$($t.Name)' (partitions=$($t.Partitions), rf=1)..."
    docker exec $Container /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server $Bootstrap `
        --create --if-not-exists `
        --topic $t.Name `
        --partitions $t.Partitions `
        --replication-factor 1
}

Write-Host "`n--- Topics list ---"
docker exec $Container /opt/kafka/bin/kafka-topics.sh --bootstrap-server $Bootstrap --list

Write-Host "`n--- Topics describe ---"
docker exec $Container /opt/kafka/bin/kafka-topics.sh --bootstrap-server $Bootstrap --describe
