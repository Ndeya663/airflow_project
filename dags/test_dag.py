from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime, timedelta

# Configuration par défaut pour les tâches
default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='test_connexion_postgres',
    default_args=default_args,
    description='Un DAG pour tester la création de DB et la connexion',
    schedule_interval=None,      # On le lancera manuellement pour le test
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['test', 'postgres'],
) as dag:

    # Tâche 1 : Créer la table si elle n'existe pas
    creer_table = PostgresOperator(
        task_id='etape_creation_table',
        postgres_conn_id='postgres_default',
        sql="""
            CREATE TABLE IF NOT EXISTS verification_airflow (
                id SERIAL PRIMARY KEY,
                date_test TIMESTAMP NOT NULL,
                resultat TEXT NOT NULL
            );
        """
    )

    # Tâche 2 : Insérer une ligne de succès
    inserer_test = PostgresOperator(
        task_id='etape_insertion_donnees',
        postgres_conn_id='postgres_default',
        sql="""
            INSERT INTO verification_airflow (date_test, resultat)
            VALUES (NOW(), 'Connexion réussie depuis Airflow !');
        """
    )

    # Définition de l'ordre : Créer d'abord, Insérer ensuite
    creer_table >> inserer_test