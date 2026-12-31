# Soutenance du mini-SIEM • Membre 2

## Quel débit choisir avec les préalertes ?

« Nous avons retenu **150 événements par seconde**. Les deux essais de cinq minutes à cette vitesse ont traité 45 000 entrées chacun. Les préalertes ont mis 1,03 puis 1,08 seconde en moyenne depuis la production. Le P95 est passé de 1,32 et 1,93 seconde à 150 événements/s à 7,77 secondes à 175. À 200, le retard augmentait et la protection a interrompu l’essai. »

![Débit et délai des préalertes](dual_capacity.png)

Les préalertes avertissent avant la clôture. À 150, les alertes définitives sont produites en moyenne 7,70 et 7,83 s après la fin théorique de la fenêtre. Depuis l’événement de référence, cela représente 67,07 et 56,29 s respectivement. La démonstration de panne utilise une charge réduite de 50/s afin de laisser de la capacité au rattrapage. [Mesures détaillées](membre2.md).

## Montrer le gain de temps

« Pour les échecs par IP, nous signalons les seuils de 3, 5 et 20 dès leur observation. Puis Flink calcule les alertes définitives et les statistiques sur les fenêtres glissantes. Nous avons comparé 36 déclenchements identiques pour douze IP, à 50 événements par seconde. La préalerte est émise après 0,91 s en moyenne, contre 11,63 s pour la confirmation. Nous gardons les deux flux séparés pour ne compter chaque alerte définitive qu’une fois. »

![Délais par événement](paired_9acd2dd0.png)

Le P95 est de 1,67 s pour les préalertes et de 15,96 s pour les alertes définitives. Le graphique mesure la production jusqu’à la détection sur les 3 000 journaux synthétiques de cet essai sans panne. Il exclut le rafraîchissement du dashboard. Les autres règles restent calculées en fin de fenêtre. Voir le [protocole et ses limites](membre2.md).

## Démontrer une vraie panne devant la professeure

Prévoir environ six minutes. Ouvrir un terminal PowerShell interactif à la racine du projet et le [tableau Flink](http://localhost:8081). Le cluster de test doit avoir un seul job RUNNING, les opérateurs Provisional IP Thresholds et Buffered Sketch Aggregation, SIEM_AUDIT=1 et les cinq topics du README. Arrêter les autres producteurs de démonstration et attendre un retard nul. Laisser Kafka et le JobManager actifs. Le membre 3 peut observer avec un groupe Kafka distinct.

```powershell
.\.venv311\Scripts\python.exe scripts/demo_soutenance.py --live
```

1. Le script crée et vérifie un savepoint, puis démarre 50 événements/s pendant trois minutes. Montrer les préalertes IP, puis les alertes définitives. Les délais affichés mesurent la détection depuis l’événement de référence. Le compteur Kafka inclut ensuite les 75 messages de progression du temps.
2. Ouvrir Checkpoints et montrer le dernier checkpoint réussi. Après environ 83 secondes, attendre le message jaune, puis appuyer sur **A** dans le terminal dans les 20 secondes. Sans cette action ou si la charge est instable, la panne est annulée.
3. Montrer que Docker signale le TaskManager arrêté, que Kafka continue à recevoir les entrées et que le retard augmente. L’affichage des opérateurs Flink peut réagir avec quelques secondes de décalage.
4. Après environ dix secondes, appuyer sur **R** dans le même terminal. Le script prévoit un redémarrage de secours après 20 secondes si le terminal reste ouvert. En cas de fermeture ou d’erreur pendant la panne, vérifier Docker et exécuter `docker start siem-flink-taskmanager` si nécessaire. Ne pas lancer un second job.
5. Repérer la restauration automatique de l’état Flink depuis le checkpoint, puis un nouveau checkpoint complet. Le redémarrage du conteneur est commandé par l’opératrice. La restauration et le rattrapage sont gérés par Flink.
6. Attendre la fin des 75 heartbeats et de l’audit. Vérifier 9 000 identifiants par branche, un retard final nul, les fenêtres exactes, les alertes attendues et les copies éventuelles. Les totaux des fenêtres et des alertes dépendent de l’alignement du début du test. La livraison reste AT_LEAST_ONCE.

Chaque exécution directe crée ses propres résultats dans results/demo_*. La commande --live ne diffuse aucun enregistrement.

## Résultats de la répétition du 30 décembre

Arrêt réel de 10,02 s à 50 événements/s, Kafka maintenu en service. Flink a restauré le checkpoint 30. Tous les opérateurs sont revenus après 52,63 s depuis la commande d’arrêt. Le checkpoint 33 a été confirmé après 66,93 s. Quatre checkpoints ont échoué pendant l’essai. Retard maximal observé de 4 009, puis zéro. Les deux branches ont retrouvé 9 000 identifiants chacune. Les 24 fenêtres et 12 alertes définitives attendues sont conformes, sans copie constatée. Les 12 préalertes sont comptées séparément. Trois préalertes pendant le rattrapage ont pris environ 22,42 s. Le test utilisait un arrêt chronométré. Le filtrage avant regroupement par IP a ensuite été ajusté pour préserver l’ordre de chaque partition.
