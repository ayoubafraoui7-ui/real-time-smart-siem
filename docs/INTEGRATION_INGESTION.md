# Interface entre ingestion et traitement

## Contrat testé

Le test scripts/check_pipeline.py vérifie les clés Kafka et les deux sorties sur le cluster de développement. Utiliser les paramètres par défaut pour les tests. Pour contrôler un export JSONL sans envoi, utiliser python scripts/check_ingestion.py suivi du chemin du fichier.

## Contrat d’entrée

Envoyer un objet JSON UTF-8 par message, sans enveloppe. Utiliser source_ip comme clé Kafka encodée en UTF-8. En local, le broker écoute sur localhost:9092. Depuis le réseau Docker siem-network, utiliser kafka:29092.

```json
{
  "event_id": "6817d388-b85c-4b67-a34e-ba46a4d002af",
  "timestamp": "2026-12-29T00:01:02.310Z",
  "produced_at": "2026-12-29T00:01:02.360Z",
  "source_ip": "192.0.2.19",
  "username": "demo",
  "status": "FAILED",
  "service": "SSH"
}
```

L’exemple illustre le format. Pour un essai en direct, actualiser les deux dates et générer un UUID par nouvelle tentative de connexion. Conserver le même UUID lors du renvoi technique d’un message. Le traitement compte chaque entrée valide. Une répétition peut déclencher une règle plus tôt.

- timestamp représente le moment de la connexion et détermine les fenêtres de 60 s, décalées de 10 s. Le désordre toléré est de 5 s par partition.
- produced_at représente le moment de la mise en production du message. Les horloges des machines doivent être synchronisées pour mesurer les latences.
- status accepte SUCCESS ou FAILED. service accepte SSH, WEB, FTP ou VPN. Le traitement accepte IPv4 et IPv6, et élimine les espaces autour du nom d’utilisateur.
- Une arrivée tardive peut encore contribuer aux fenêtres ouvertes. Publier une archive datée dans un flux déjà avancé risque de rendre ses fenêtres inaccessibles. Prévoir un essai isolé pour les relectures.
- Flink envoie les erreurs dans invalid-logs. Le dashboard lit security-alerts et security-metrics. Le producteur ne doit écrire que sur auth-logs.
