# Démonstration des connexions simultanées

## Préalertes IP en direct

Lire aussi `security-prealerts` (3 partitions) pour une carte « Seuils franchis ». Dédupliquer par `prealert_id`. Les messages portent `phase=PROVISIONAL`, `source_ip`, `alert_type`, `threshold`, `failure_count`, `severity`, `event_id`, `timestamp`, `produced_at`, `detected_at`, `window_start_ms` et `window_end_ms`. Seuls les seuils IP de 3, 5 et 20 échecs sont anticipés. Le calcul suit les arrivées encore admissibles. Les événements tardifs peuvent modifier l’événement de référence. Le délai de répétition de 60 s est indépendant pour chaque règle et IP.

Conserver les totaux officiels sur `security-alerts` uniquement. Pour rapprocher les deux affichages, comparer IP, type et fin de fenêtre. Ne pas supposer que chaque préalerte a une confirmation de même event_id. Mesurer séparément le délai d’affichage du dashboard.

**Projet 6 · FSBM · Traitement des données en temps réel**
Les trois producteurs simulent des journaux d’authentification. Ils ne se connectent à aucun service d’authentification. Le membre 1 peut reproduire la charge, le membre 2 vérifie les fenêtres et les règles, le membre 3 peut développer son dashboard avec les fichiers JSONL puis se brancher sur Kafka.

## Indicateurs du dashboard

| Vue | Source et traitement |
|---|---|
| Flux d’alertes | security-alerts, une ligne par alert_id, conserver le premier detected_at et trier par date de détection |
| Gravité | Grouper les alertes distinctes par severity et alert_type sur la période sélectionnée |
| Activité de la dernière minute | security-metrics, choisir le plus grand window_end_ms, afficher total_events, total_failed, total_success et failure_rate déjà en pourcentage |
| Évolution | Un point par fin de fenêtre toutes les 10 s, sans additionner les fenêtres de 60 s |
| IP à surveiller | approximate_top_k, afficher source_ip, estimated_count et lower_bound. Indiquer que le classement est approximatif |
| Cardinalité | unique_ips_estimated, estimation HLL des IP de tous les événements |
| Santé de la chaîne | Lag du groupe siem-flink-processing par partition, dernier checkpoint complet, nombre de sous-tâches et délai depuis la dernière métrique |
| Rejets | invalid-logs, afficher error et rejected_at. Éviter de diffuser raw_log |

Les compteurs de fenêtre incluent les heartbeats SUCCESS qui font avancer le temps événementiel. Pour compter les connexions métier hors heartbeats, utiliser le manifeste de test ou une agrégation dédiée. failure_count est le nombre observé au déclenchement de la règle. Une même série peut franchir plusieurs seuils.
