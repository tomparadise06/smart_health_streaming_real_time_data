# M7 – DAG Airflow quotidien `rapport_quotidien_sante` (PC, Docker)

`extraire → controler_qualite → (agreger, evaluer_modele) → generer_rapport`, sur une journée achevée (00h–24h UTC) lue dans PostgreSQL sur le Pi.

- Reprise : 2 nouvelles tentatives par tâche (1 min) ; un échec de qualité (`AirflowFailException`) n'est pas réessayé.
- Idempotence : fichiers `rapports/<jour>/` écrasés de façon atomique, `INSERT … ON CONFLICT (jour) DO UPDATE`.
- Paramètre facultatif `jour` (AAAA-MM-JJ) pour rejouer une journée.

## Lancement
```powershell
copy .env.example .env      # puis mettre le mot de passe de airflow_rapport dans .env (jamais versionné)
docker compose up -d
docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated   # mot de passe admin
```
Interface : http://localhost:8080 · Test d'une journée :
```powershell
docker compose exec airflow airflow dags test rapport_quotidien_sante --conf '{"jour": "2026-12-17"}'
```
Pré-requis côté Pi : `listen_addresses` incluant l'IP du Pi et, dans `pg_hba.conf` :
`host health airflow_rapport 172.20.10.0/28 scram-sha-256`
