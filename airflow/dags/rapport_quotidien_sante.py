"""
Smart Health Streaming – M7 : DAG quotidien « rapport_quotidien_sante »

Traite UNE journée ACHEVÉE (00:00 -> 24:00 UTC) lue dans PostgreSQL (Raspberry Pi) :

    extraire -> controler_qualite -> agreger -> evaluer_modele -> generer_rapport

- Idempotence : chaque tâche écrit dans rapports/<jour>/ en ÉCRASANT ses fichiers, et le rapport
  est enregistré avec INSERT ... ON CONFLICT (jour) DO UPDATE : relancer la même journée donne
  le même résultat, sans doublon.
- Reprise après échec : chaque tâche est réessayée 2 fois (1 min d'attente) ; après un échec
  définitif, on corrige la cause puis on relance (« Clear ») uniquement la tâche en échec et la suite.
- Connexion : « health_pg », fournie par la variable d'environnement AIRFLOW_CONN_HEALTH_PG
  (fichier .env non versionné). Compte airflow_rapport : lecture seule sur mesures/alertes.
- Paramètre « jour » (facultatif, AAAA-MM-JJ) : rejouer une journée précise lors d'un lancement manuel.

Données simulées : aucune alerte n'est un diagnostic médical.
"""
import csv
import json
import statistics
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk.exceptions import AirflowFailException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

CONN_ID = "health_pg"
DOSSIER = Path("/opt/airflow/rapports")
MESURES = ("hr", "spo2", "temp")

# Seuils du contrôle qualité
MIN_MESURES = 100            # en dessous : journée inexploitable -> échec
MIN_PCT_OK = 50.0            # moins de 50 % de mesures « ok » -> échec

# Références issues du notebook M5 (jeu de test étiqueté)
REFERENCE_M5 = {"zscore": {"precision": 0.82, "rappel": 0.33, "fp_pour_1000": 20.2},
                "isolation_forest": {"precision": 0.88, "rappel": 0.90, "fp_pour_1000": 35.4}}


def bornes_journee():
    """Intervalle traité : le paramètre « jour » s'il est fourni, sinon l'intervalle Airflow."""
    ctx = get_current_context()
    jour = ctx["params"].get("jour")
    if jour:
        debut = datetime.strptime(jour, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        return debut, debut + timedelta(days=1)
    return ctx["data_interval_start"], ctx["data_interval_end"]


def dossier_du_jour(debut):
    d = DOSSIER / debut.strftime("%Y-%m-%d")
    d.mkdir(parents=True, exist_ok=True)
    return d


def ecrire_csv(chemin, colonnes, lignes):
    tmp = chemin.with_suffix(".tmp")                  # écriture atomique : pas de fichier à moitié écrit
    with tmp.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(colonnes)
        w.writerows(lignes)
    tmp.replace(chemin)


def lire_csv(chemin):
    with chemin.open(encoding="utf-8") as f:
        return list(csv.DictReader(f))


def nombre(x):
    return float(x) if x not in (None, "", "None") else None


@dag(
    dag_id="rapport_quotidien_sante",
    description="M7 – rapport quotidien : extraction, qualité, agrégats, évaluation du modèle, rapport",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),   # une journée complète, 00h->24h UTC
    start_date=datetime(2026, 12, 17, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    params={"jour": Param(None, type=["null", "string"], format="date",
                          description="Facultatif : journée à traiter (AAAA-MM-JJ)")},
    tags=["smart-health", "M7"],
)
def rapport_quotidien_sante():

    @task
    def extraire():
        """Copie les mesures et alertes de la journée dans des CSV (intervalle [début, fin[)."""
        debut, fin = bornes_journee()
        dossier = dossier_du_jour(debut)
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        col_m = ["event_id", "device_id", "seq", "timestamp_utc", "ingest_ts", "hr", "spo2", "temp",
                 "quality_flag", "etat_mesure"]
        utc = lambda c: f"to_char({c} AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.MS')"   # heures en UTC
        sel_m = [utc(c) if c in ("timestamp_utc", "ingest_ts") else c for c in col_m]
        mesures = hook.get_records(
            f"SELECT {', '.join(sel_m)} FROM mesures WHERE timestamp_utc >= %s AND timestamp_utc < %s "
            "ORDER BY device_id, timestamp_utc", parameters=(debut, fin))
        col_a = ["alert_id", "kind", "methode", "device_id", "event_id", "timestamp_utc", "alert_ts", "score"]
        sel_a = [utc(c) if c in ("timestamp_utc", "alert_ts") else c for c in col_a]
        alertes = hook.get_records(
            f"SELECT {', '.join(sel_a)} FROM alertes WHERE alert_ts >= %s AND alert_ts < %s "
            "ORDER BY alert_ts", parameters=(debut, fin))
        ecrire_csv(dossier / "mesures.csv", col_m, mesures)
        ecrire_csv(dossier / "alertes.csv", col_a, alertes)
        print(f"Journée {debut:%Y-%m-%d} : {len(mesures)} mesures, {len(alertes)} alertes extraites")
        return {"jour": f"{debut:%Y-%m-%d}", "dossier": str(dossier),
                "nb_mesures": len(mesures), "nb_alertes": len(alertes)}

    @task
    def controler_qualite(extrait):
        """Contrôle qualité. Échoue (sans réessai) si la journée est inexploitable."""
        mesures = lire_csv(Path(extrait["dossier"]) / "mesures.csv")
        n = len(mesures)
        if n < MIN_MESURES:
            raise AirflowFailException(f"Journée {extrait['jour']} inexploitable : {n} mesures (< {MIN_MESURES})")
        flags = defaultdict(int)
        for m in mesures:
            flags[m["quality_flag"] or "inconnu"] += 1
        pct = {k: round(100 * v / n, 2) for k, v in flags.items()}
        doublons = n - len({m["event_id"] for m in mesures})
        trous, par_appareil = 0, defaultdict(list)
        for m in mesures:
            if m["seq"] not in ("", None):
                par_appareil[m["device_id"]].append(int(m["seq"]))
        for seqs in par_appareil.values():
            seqs.sort()
            trous += sum(b - a - 1 for a, b in zip(seqs, seqs[1:]) if b - a > 1)
        valeurs_vides = {k: sum(1 for m in mesures if nombre(m[k]) is None) for k in MESURES}
        qualite = {"nb_mesures": n, "repartition_pct": pct, "doublons_event_id": doublons,
                   "mesures_manquantes_seq": trous, "valeurs_vides": valeurs_vides,
                   "appareils": sorted(par_appareil)}
        print(json.dumps(qualite, ensure_ascii=False, indent=2))
        if pct.get("ok", 0) < MIN_PCT_OK:
            raise AirflowFailException(f"Qualité insuffisante : {pct.get('ok', 0)} % de mesures ok (< {MIN_PCT_OK} %)")
        return qualite

    @task
    def agreger(extrait, qualite):
        """Agrégats par appareil et par heure (moyenne, min, max) + synthèse de la journée."""
        mesures = lire_csv(Path(extrait["dossier"]) / "mesures.csv")
        groupes = defaultdict(lambda: defaultdict(list))
        jour_appareil = defaultdict(lambda: defaultdict(list))
        for m in mesures:
            heure = m["timestamp_utc"][:13]                 # "AAAA-MM-JJ HH"
            for k in MESURES:
                v = nombre(m[k])
                if v is not None:
                    groupes[(m["device_id"], heure)][k].append(v)
                    jour_appareil[m["device_id"]][k].append(v)
        lignes = []
        for (dev, heure), vals in sorted(groupes.items()):
            ligne = [dev, heure + ":00", max(len(v) for v in vals.values())]
            for k in MESURES:
                v = vals.get(k, [])
                ligne += [round(statistics.fmean(v), 2), round(min(v), 2), round(max(v), 2)] if v else ["", "", ""]
            lignes.append(ligne)
        colonnes = ["device_id", "heure_utc", "nb"] + [f"{k}_{s}" for k in MESURES for s in ("moy", "min", "max")]
        ecrire_csv(Path(extrait["dossier"]) / "agregats_horaires.csv", colonnes, lignes)
        synthese = {dev: {k: {"moy": round(statistics.fmean(v), 2), "min": round(min(v), 2), "max": round(max(v), 2)}
                          for k, v in vals.items() if v}
                    for dev, vals in jour_appareil.items()}
        print(json.dumps(synthese, ensure_ascii=False, indent=2))
        return {"heures_couvertes": len({h for _, h in groupes}), "par_appareil": synthese}

    @task
    def evaluer_modele(extrait, qualite):
        """Suivi du détecteur M5 sur la journée (données sans étiquette -> indicateurs indirects)."""
        dossier = Path(extrait["dossier"])
        n = qualite["nb_mesures"]
        alertes = [a for a in lire_csv(dossier / "alertes.csv") if a["kind"] == "anomaly"]
        par_methode = defaultdict(set)
        for a in alertes:
            par_methode[a["methode"]].add(a["event_id"])
        z, iso = par_methode.get("zscore", set()), par_methode.get("isolation_forest", set())
        union = z | iso
        evaluation = {
            "alertes_pour_1000_mesures": {m: round(1000 * len(s) / n, 1) for m, s in par_methode.items()},
            "pct_mesures_signalees": {m: round(100 * len(s) / n, 2) for m, s in par_methode.items()},
            "accord_zscore_iforest": round(len(z & iso) / len(union), 3) if union else None,
            "reference_m5": REFERENCE_M5,
            "avertissement": "Indicateurs sans étiquette : un taux d'alertes élevé peut venir d'épisodes "
                             "simulés (ANOMALY_PROB > 0) et pas d'une dérive du modèle.",
        }
        print(json.dumps(evaluation, ensure_ascii=False, indent=2))
        return evaluation

    @task
    def generer_rapport(extrait, qualite, agregats, evaluation):
        """Écrit rapport_<jour>.md et l'enregistre en base (remplacé si la journée est relancée)."""
        jour = extrait["jour"]
        dossier = Path(extrait["dossier"])
        ctx = get_current_context()
        lignes = [f"# Rapport quotidien Smart Health – {jour} (UTC)", "",
                  f"_Généré le {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC par le DAG "
                  f"`{ctx['dag'].dag_id}` (run `{ctx['run_id']}`). Données simulées : pas un diagnostic médical._", "",
                  "## 1. Volume", f"- Mesures : **{qualite['nb_mesures']}** – alertes : **{extrait['nb_alertes']}**",
                  f"- Appareils : {', '.join(qualite['appareils'])} – heures couvertes : {agregats['heures_couvertes']}", "",
                  "## 2. Qualité",
                  f"- Répartition (%) : {qualite['repartition_pct']}",
                  f"- Doublons event_id : {qualite['doublons_event_id']} – mesures manquantes (trous de seq) : "
                  f"{qualite['mesures_manquantes_seq']}",
                  f"- Valeurs vides : {qualite['valeurs_vides']}", "",
                  "## 3. Agrégats de la journée", "| Appareil | Mesure | Moyenne | Min | Max |", "|---|---|---|---|---|"]
        for dev, vals in agregats["par_appareil"].items():
            for k, s in vals.items():
                lignes.append(f"| {dev} | {k} | {s['moy']} | {s['min']} | {s['max']} |")
        lignes += ["", "Détail par heure : `agregats_horaires.csv`.", "",
                   "## 4. Évaluation du modèle (M5)",
                   f"- Alertes pour 1000 mesures : {evaluation['alertes_pour_1000_mesures']}",
                   f"- Part de mesures signalées (%) : {evaluation['pct_mesures_signalees']}",
                   f"- Accord z-score / Isolation Forest (Jaccard) : {evaluation['accord_zscore_iforest']}",
                   f"- Référence M5 (jeu de test étiqueté) : {evaluation['reference_m5']}",
                   f"- ⚠️ {evaluation['avertissement']}", ""]
        rapport = dossier / f"rapport_{jour}.md"
        tmp = rapport.with_suffix(".tmp")
        tmp.write_text("\n".join(lignes), encoding="utf-8")
        tmp.replace(rapport)

        indicateurs = {"qualite": qualite, "agregats": agregats, "evaluation": evaluation,
                       "run_id": ctx["run_id"]}
        PostgresHook(postgres_conn_id=CONN_ID).run(
            "INSERT INTO rapports_quotidiens (jour, genere_le, nb_mesures, indicateurs) "
            "VALUES (%s, now(), %s, %s::jsonb) "
            "ON CONFLICT (jour) DO UPDATE SET genere_le = now(), nb_mesures = EXCLUDED.nb_mesures, "
            "indicateurs = EXCLUDED.indicateurs",
            parameters=(jour, qualite["nb_mesures"], json.dumps(indicateurs, ensure_ascii=False)))
        print(f"Rapport écrit : {rapport} et enregistré dans rapports_quotidiens (jour = {jour})")
        return str(rapport)

    extrait = extraire()
    qualite = controler_qualite(extrait)
    agregats = agreger(extrait, qualite)
    evaluation = evaluer_modele(extrait, qualite)
    generer_rapport(extrait, qualite, agregats, evaluation)


rapport_quotidien_sante()
