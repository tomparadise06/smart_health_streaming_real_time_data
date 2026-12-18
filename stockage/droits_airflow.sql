-- M7 : table des rapports quotidiens produits par le DAG Airflow
CREATE TABLE IF NOT EXISTS rapports_quotidiens (
    jour         DATE PRIMARY KEY,          -- un seul rapport par jour -> idempotence
    genere_le    TIMESTAMPTZ DEFAULT now(),
    nb_mesures   INTEGER,
    indicateurs  JSONB                      -- qualité, agrégats, évaluation du modèle
);

-- M9 : moindre privilège pour le compte de service d'Airflow
-- (créer le compte avant : sudo -u postgres createuser --pwprompt airflow_rapport)
GRANT CONNECT ON DATABASE health TO airflow_rapport;
GRANT USAGE ON SCHEMA public TO airflow_rapport;
GRANT SELECT ON mesures, alertes TO airflow_rapport;
GRANT SELECT, INSERT, UPDATE, DELETE ON rapports_quotidiens TO airflow_rapport;
