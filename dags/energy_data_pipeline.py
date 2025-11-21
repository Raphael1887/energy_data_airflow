from airflow import DAG
from airflow.decorators import task
from airflow.utils.dates import days_ago
from datetime import timedelta, datetime
import logging
from sensors.api_sensor import APISensor
import os
import pandas as pd

# -------------------------
# Configuration par défaut
# -------------------------
default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'retry_exponential_backoff': True,
}

# -------------------------
# Définition du DAG
# -------------------------
with DAG(
    dag_id='energy_data_pipeline',
    default_args=default_args,
    description='Pipeline ETL quotidien pour les données énergétiques tertiaires',
    schedule_interval='0 6 * * *',
    start_date=days_ago(1),
    dagrun_timeout=timedelta(hours=2),
    tags=['production', 'energy', 'etl'],
    catchup=False
) as dag:

    # -------------------------
    # 1. Vérification API
    # -------------------------
    @task(task_id='check_api_availability')
    def check_api_availability():
        APISensor(task_id="check_api_availability", http_conn_id="http_data_gouv_api")

    # -------------------------
    # 2. Extraction CSV → Parquet
    # -------------------------
    @task(task_id='extract_energy_data')
    def extract_energy_data():
        import requests

        logging.info("Téléchargement des données depuis data.gouv.fr...")
        DATA_URL = "https://www.data.gouv.fr/api/1/datasets/r/ab58f6c8-2f11-4e20-946a-4c6251546935"
        local_dir = "/tmp/airflow"
        os.makedirs(local_dir, exist_ok=True)
        csv_path = f"{local_dir}/energy_data_raw.csv"
        parquet_path = f"{local_dir}/energy_data_raw.parquet"

        response = requests.get(DATA_URL)
        if response.status_code != 200:
            raise Exception(f"Erreur téléchargement dataset : HTTP {response.status_code}")
        with open(csv_path, "wb") as f:
            f.write(response.content)

        logging.info(f"CSV téléchargé dans : {csv_path}")
        df = pd.read_csv(csv_path)
        df.to_parquet(parquet_path, index=False)
        logging.info(f"Parquet généré : {parquet_path}")
        return parquet_path

    # -------------------------
    # 3. Validation qualité
    # -------------------------
    @task(task_id='validate_data_quality')
    def validate_data_quality(file_path: str):
        logging.info(f"Validation de la qualité des données : {file_path}")
        df = pd.read_parquet(file_path)
        total_rows = len(df)
        if total_rows == 0:
            raise ValueError("Dataset vide — impossible de valider la qualité.")

        logging.info(f"Lignes totales : {total_rows}")
        critical_columns = [
            "annee_consommation",
            "meta_categorie_activite",
            "categorie_activite",
            "nombre_declaration",
            "surface_declaree",
            "consommation_declaree"
        ]
        missing = [c for c in critical_columns if c not in df.columns]
        if missing:
            raise ValueError(f"Colonnes critiques manquantes : {missing}")

        df_valid = df.copy()
        df_valid["annee_consommation"] = pd.to_numeric(df_valid["annee_consommation"], errors="coerce")
        df_valid = df_valid[df_valid["annee_consommation"].notna()]
        df_valid["annee_consommation"] = df_valid["annee_consommation"].astype(int)

        for col in critical_columns:
            df_valid = df_valid[df_valid[col].notna()]

        if "nombre_declaration" in df_valid.columns:
            df_valid = df_valid[df_valid["nombre_declaration"] > 0]
        if "surface_declaree" in df_valid.columns:
            df_valid = df_valid[df_valid["surface_declaree"] > 0]
        if "consommation_declaree" in df_valid.columns:
            df_valid = df_valid[df_valid["consommation_declaree"] >= 0]

        current_year = datetime.now().year
        df_valid = df_valid[
            (df_valid["annee_consommation"] >= 1990) &
            (df_valid["annee_consommation"] <= current_year)
        ]

        df_valid = df_valid.drop_duplicates()
        valid_rows = len(df_valid)
        score = valid_rows / total_rows
        logging.info(f"Score qualité : {score:.2%} ({valid_rows}/{total_rows})")
        if score < 0.75:
            raise ValueError(f"Score qualité insuffisant : {score:.2%} (< 75%)")

        logging.info("Validation des données : OK ✔️")
        return True

    # -------------------------
    # 4. Transformation avec Pandas
    # -------------------------
    @task(task_id='transform_data')
    def transform_data(is_valid: bool):
        if not is_valid:
            raise ValueError("La qualité des données est insuffisante.")
        logging.info("Transformation des données avec Pandas...")

        input_path = "/tmp/airflow/energy_data_raw.parquet"
        output_path = "/tmp/airflow/energy_data_clean.parquet"
        reference_path = "/opt/airflow/dags/reference/categories_reference.csv"

        df = pd.read_parquet(input_path)
        if os.path.exists(reference_path):
            ref = pd.read_csv(reference_path)
            df = df.merge(ref, how="left", left_on="categorie_activite", right_on="categorie_activite")

        # Normalisation noms colonnes
        df.columns = [c.lower().replace(" ", "_") for c in df.columns]

        # Nettoyage texte
        for col_name in ["meta_categorie_activite", "categorie_activite", "sous_categorie_activite"]:
            if col_name in df.columns:
                df[col_name] = df[col_name].str.strip()

        # Conversion unités kWh → MWh
        df["consommation_mwh"] = df["consommation_declaree"] / 1000

        df.to_parquet(output_path, index=False)
        logging.info(f"Transformation terminée, fichier clean : {output_path}")
        return output_path

    # -------------------------
    # 5. Calcul KPI
    # -------------------------
    @task(task_id='calculate_kpi')
    def calculate_kpi(clean_data_path: str):
        logging.info(f"Calcul des KPIs sur {clean_data_path}...")
        df = pd.read_parquet(clean_data_path)

        # Consommation moyenne par type de bâtiment
        if "categorie_activite" in df.columns:
            avg_consumption = df.groupby("categorie_activite")["consommation_mwh"].mean()
            logging.info("Consommation moyenne par type de bâtiment :")
            logging.info(avg_consumption)

        # Évolution mensuelle/annuelle
        if "annee_consommation" in df.columns:
            if "date_releve" in df.columns:
                df["date_releve"] = pd.to_datetime(df["date_releve"], errors="coerce")
                monthly_consumption = df.groupby(df["date_releve"].dt.to_period("M"))["consommation_mwh"].sum()
            else:
                monthly_consumption = df.groupby("annee_consommation")["consommation_mwh"].sum()
            logging.info("Évolution mensuelle/annuelle de la consommation :")
            logging.info(monthly_consumption)

        # Top bâtiments énergivores
        if "surface_declaree" in df.columns and "consommation_mwh" in df.columns:
            df["conso_mwh_par_m2"] = df["consommation_mwh"] / df["surface_declaree"]
            top_buildings = df.sort_values("conso_mwh_par_m2", ascending=False).head(10)
            logging.info("Top 10 bâtiments les plus énergivores (MWh/m²) :")
            logging.info(top_buildings[["categorie_activite", "sous_categorie_activite", "conso_mwh_par_m2"]])

        # Indicateurs performance énergétique
        total_energy = df["consommation_mwh"].sum()
        total_surface = df["surface_declaree"].sum()
        kpi_ep_moy = total_energy / total_surface if total_surface > 0 else 0
        logging.info(f"Consommation totale (MWh) : {total_energy}")
        logging.info(f"Surface totale (m²) : {total_surface}")
        logging.info(f"Performance énergétique moyenne (MWh/m²) : {kpi_ep_moy:.3f}")

        return True

    # -------------------------
    # 6. Chargement vers DWH
    # -------------------------

    @task(task_id='load_to_warehouse')
    def load_to_warehouse(clean_data_path: str):
        import pandas as pd
        import logging
        from sqlalchemy import create_engine, text
    
        logging.info(f"Chargement des données vers le Data Warehouse depuis {clean_data_path}...")
    
        # Lecture des données transformées
        df = pd.read_parquet(clean_data_path)
    
        # -------------------------
        # Nettoyage avant insertion
        # -------------------------
        logging.info("Nettoyage des données avant insertion...")
        df["annee_consommation"] = pd.to_numeric(df["annee_consommation"], errors="coerce")
        df = df[df["annee_consommation"].notna()]
        df["annee_consommation"] = df["annee_consommation"].astype(int)
    
        # Connexion Postgres (Airflow Connection "postgres_dwh")
        # Remplacez user/password/host/dbname par vos infos si nécessaire
        engine = create_engine("postgresql+psycopg2://airflow:airflow@postgres:5432/airflow")
    
        with engine.begin() as conn:
            # 1️⃣ Création de la table si elle n'existe pas
            conn.execute(text("""
            CREATE TABLE IF NOT EXISTS energy_data (
                annee_consommation INT,
                meta_categorie_activite TEXT,
                categorie_activite TEXT,
                sous_categorie_activite TEXT,
                nombre_declaration INT,
                surface_declaree FLOAT,
                consommation_mwh FLOAT,
                PRIMARY KEY (annee_consommation, meta_categorie_activite, categorie_activite, sous_categorie_activite)
            );
            """))
    
            # 2️⃣ Insertion incrémentale (upsert)
            for idx, row in df.iterrows():
                conn.execute(text("""
                INSERT INTO energy_data (
                    annee_consommation,
                    meta_categorie_activite,
                    categorie_activite,
                    sous_categorie_activite,
                    nombre_declaration,
                    surface_declaree,
                    consommation_mwh
                ) VALUES (
                    :annee_consommation,
                    :meta_categorie_activite,
                    :categorie_activite,
                    :sous_categorie_activite,
                    :nombre_declaration,
                    :surface_declaree,
                    :consommation_mwh
                )
                ON CONFLICT (annee_consommation, meta_categorie_activite, categorie_activite, sous_categorie_activite)
                DO UPDATE SET
                    nombre_declaration = EXCLUDED.nombre_declaration,
                    surface_declaree = EXCLUDED.surface_declaree,
                    consommation_mwh = EXCLUDED.consommation_mwh;
                """), **row.to_dict())
    
        logging.info("Chargement terminé avec succès ✔️")
        return True


    # -------------------------
    # 7. Rapport
    # -------------------------
    @task(task_id='generate_daily_report')
    def generate_daily_report(**kwargs):
        import json
        import os
        import logging
        import pandas as pd
        from datetime import datetime
        from airflow.utils.state import State

        logging.info("Génération du rapport quotidien JSON...")

        report = {
            "date_execution": datetime.now().isoformat(),
            "tasks": {},
            "alerts": []
        }

        # Récupération du dag_run depuis le contexte
        dag_run = kwargs.get('dag_run')
        if not dag_run:
            raise ValueError("Impossible de récupérer le dag_run depuis le contexte")

        # Récupérer les TaskInstances
        ti_list = dag_run.get_task_instances()

        for ti in ti_list:
            start_time = ti.start_date.isoformat() if ti.start_date else None
            end_time = ti.end_date.isoformat() if ti.end_date else None
            duration = (ti.end_date - ti.start_date).total_seconds() if ti.start_date and ti.end_date else None
            state = ti.state

            report["tasks"][ti.task_id] = {
                "state": state,
                "start_time": start_time,
                "end_time": end_time,
                "duration_sec": duration
            }

            if state != State.SUCCESS:
                report["alerts"].append(f"Tâche '{ti.task_id}' a échoué ou n'est pas terminée : {state}")

        # Nombre de lignes traitées pour le fichier transformé
        try:
            clean_data_path = "/tmp/airflow/energy_data_clean.parquet"
            if os.path.exists(clean_data_path):
                df = pd.read_parquet(clean_data_path)
                report["tasks"]["transform_data"]["rows_processed"] = len(df)
        except Exception as e:
            report["alerts"].append(f"Erreur lecture fichier clean data : {e}")

        # Sauvegarde du rapport JSON
        report_path = "/tmp/airflow/daily_report.json"
        with open(report_path, "w") as f:
            json.dump(report, f, indent=4)

        logging.info(f"Rapport JSON généré : {report_path}")
        return report_path


    # -------------------------
    # 8. Notification (simulation) avec @task
    # -------------------------
    @task(task_id='send_notification')
    def send_notification(report_json_str: str):
        import json
        import logging
    
        logging.info("Préparation de la notification...")
    
        # Charger le rapport JSON
        try:
            report = json.loads(report_json_str)
        except Exception as e:
            logging.error(f"Impossible de charger le rapport JSON : {e}")
            report = {"alerts": ["Erreur lecture rapport JSON"]}
    
        # Construire le "message"
        body = f"Bonjour raphael.jourdan@ynov.com,\n\nRésumé du pipeline Energy Data Pipeline :\n\n"
    
        for task_id, stats in report.get("tasks", {}).items():
            body += f"- {task_id}: état={stats.get('state')}, durée={stats.get('duration_sec')}s"
            if "rows_processed" in stats:
                body += f", lignes traitées={stats['rows_processed']}"
            body += "\n"
    
        if report.get("alerts"):
            body += "\n⚠️ ALERTES :\n"
            for alert in report["alerts"]:
                body += f"- {alert}\n"
        else:
            body += "\nAucune alerte détectée ✔️\n"
    
        # Simuler l'envoi d'email en log
        logging.info("=== Contenu de la notification ===")
        logging.info(body)
        logging.info("=== Fin de la notification ===")
    
        return "Notification simulée avec succès"



    # -------------------------
    # Orchestration des dépendances
    # -------------------------
    api_status = check_api_availability()
    raw_data = extract_energy_data()
    api_status >> raw_data

    validation_status = validate_data_quality(raw_data)
    raw_data >> validation_status

    clean_data_path = transform_data(validation_status)
    validation_status >> clean_data_path

    kpi_data = calculate_kpi(clean_data_path)
    clean_data_path >> kpi_data

    loading = load_to_warehouse(clean_data_path)  # <-- reçoit maintenant le fichier transformé
    clean_data_path >> loading

    report = generate_daily_report()
    loading >> report

    send_notification(report)