# Dataset CIC-IDS2017

Source officielle : https://www.unb.ca/cic/datasets/ids-2017.html

> **Important :** Les données CIC-IDS2017 sont des **flux réseau** (générés par CICFlowMeter) et ne doivent pas être confondues avec les logs d'authentification (`auth-logs`). Elles utilisent un schéma JSON distinct via `producer/replay_cic.py`.

## Utilisation

1. Télécharger `MachineLearningCVE.zip` (CSV prétraités) depuis le site officiel UNB et placer les CSV dans ce dossier (`data/cic-ids2017/`).
   - Exemple recommandé : `Tuesday-WorkingHours.pcap_ISCX.csv` (contient `BENIGN`, `FTP-Patator` et `SSH-Patator`, ~135 Mo) ou `Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv`.
   - Miroir direct Hugging Face pour `Tuesday-WorkingHours.pcap_ISCX.csv` :
     ```powershell
     curl.exe -L -o data\cic-ids2017\Tuesday-WorkingHours.pcap_ISCX.csv "https://huggingface.co/datasets/Arsalan14/CIC-IDS2017/resolve/main/Tuesday-WorkingHours.pcap_ISCX.csv"
     ```
2. Analyser la structure et les labels :
   ```powershell
   .\.venv311\Scripts\python.exe producer\replay_cic.py --input data\cic-ids2017\Tuesday-WorkingHours.pcap_ISCX.csv --summarize
   ```
3. Extraire un échantillon équilibré (1000 lignes) :
   ```powershell
   .\.venv311\Scripts\python.exe producer\replay_cic.py --input data\cic-ids2017\Tuesday-WorkingHours.pcap_ISCX.csv --sample-out data\cic-ids2017\sample.csv --sample-size 1000
   ```
4. Rejouer en dry-run :
   ```powershell
   .\.venv311\Scripts\python.exe producer\replay_cic.py --input data\cic-ids2017\sample.csv --rate 10 --count 20
   ```

## Catégories principales du dataset

- **Normal :** `BENIGN`
- **Attaques :** `FTP-Patator`, `SSH-Patator`, `DoS Hulk`, `DoS GoldenEye`, `DoS slowloris`, `DoS Slowhttptest`, `Heartbleed`, `Web Attack - Brute Force`, `Web Attack - XSS`, `Web Attack - Sql Injection`, `Infiltration`, `Bot`, `PortScan`, `DDoS`
