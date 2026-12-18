# M6 – Stockage PostgreSQL et tableau de bord (Raspberry Pi)

| Fichier | Rôle |
|---|---|
| `schema.sql` | tables `mesures` (clé `event_id`) et `alertes` (clé `alert_id`), index `(device_id, timestamp_utc)` |
| `droits_airflow.sql` | table `rapports_quotidiens` et droits du compte `airflow_rapport` (lecture seule sur les données) |
| `stockage.py` | consommateur Kafka `health.clean` + `health.alerts` → PostgreSQL, `ON CONFLICT DO NOTHING`, commit base puis commit Kafka |
| `tableau_de_bord.py` | Streamlit : fraîcheur, courbes temporelles (anomalies en rouge), liste des anomalies |

## Installation (Pi)
```bash
sudo apt install postgresql
sudo -u postgres createuser --pwprompt health_app
sudo -u postgres createdb -O health_app health
~/venv/bin/pip install "psycopg[binary]" streamlit altair pandas
```

## Lancement
Aucun mot de passe dans le code : les variables standard `PG*` sont lues par psycopg.
```bash
read -s -p "Mot de passe PostgreSQL : " PGPASSWORD && export PGPASSWORD && echo
export PGHOST=localhost PGUSER=health_app PGDATABASE=health
psql -f stockage/schema.sql
~/venv/bin/python stockage/stockage.py
~/venv/bin/streamlit run stockage/tableau_de_bord.py --server.address 0.0.0.0 --browser.gatherUsageStats false
```
Tableau de bord : http://<IP du Pi>:8501
