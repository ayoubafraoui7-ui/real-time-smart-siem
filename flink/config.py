import os

# =========================
# Kafka configuration
# =========================

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:29092"
)

INPUT_TOPIC = os.getenv("TOPIC_AUTH_LOGS", "auth-logs")
ALERTS_TOPIC = os.getenv("TOPIC_SECURITY_ALERTS", "security-alerts")
PREALERTS_TOPIC = os.getenv("TOPIC_SECURITY_PREALERTS", "security-prealerts")
METRICS_TOPIC = os.getenv("TOPIC_SECURITY_METRICS", "security-metrics")
INVALID_TOPIC = os.getenv("TOPIC_INVALID_LOGS", "invalid-logs")

KAFKA_GROUP_ID = "siem-flink-processing"

# =========================
# Stream processing
# =========================

WINDOW_SIZE_SECONDS = 60
WINDOW_SLIDE_SECONDS = 10
WATERMARK_DELAY_SECONDS = 5
SOURCE_IDLE_TIMEOUT_SECONDS = 15
CHECKPOINT_INTERVAL_MS = 10000
PARALLELISM = 2

# =========================
# Detection thresholds
# =========================

REPEATED_FAILURES_THRESHOLD = 3
BRUTE_FORCE_THRESHOLD = 5
CRITICAL_FAILURES_THRESHOLD = 20
PASSWORD_SPRAYING_THRESHOLD = 5
DISTRIBUTED_ATTACK_THRESHOLD = 5

ALERT_COOLDOWN_SECONDS = 60

# =========================
# Sketches configuration
# =========================

CMS_EPSILON = 0.001
CMS_DELTA = 0.01

HLL_PRECISION = 12

TOP_K = 10
SPACE_SAVING_CAPACITY = 50

# =========================
# Data validation
# =========================

VALID_STATUSES = {"SUCCESS", "FAILED"}

VALID_SERVICES = {
    "SSH",
    "WEB",
    "FTP",
    "VPN"
}
