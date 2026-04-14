from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from datetime import datetime

# 1. Fonction d'extraction et transformation
def etl_process():
    # Connexion à Postgres via le Hook (utilise le Connection Id configuré dans l'UI)
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # EXTRACTION : Récupérer les données
    conn = pg_hook.get_conn()
    cursor = conn.cursor()
    cursor.execute("SELECT id, produit, prix FROM source_table;")
    rows = cursor.fetchall()
    
    # TRANSFORMATION : Exemple - Appliquer une remise de 10%
    transformed_data = []
    for row in rows:
        new_price = float(row[2]) * 0.9  # On réduit le prix
        transformed_data.append((row[0], row[1], new_price))
    
    # CHARGEMENT : Insérer dans la table cible
    # On vide d'abord la table cible (optionnel selon ton besoin)
    cursor.execute("DELETE FROM target_table;")
    
    # Insertion des nouvelles données
    insert_sql = "INSERT INTO target_table (id, produit, prix_promo) VALUES (%s, %s, %s)"
    cursor.executemany(insert_sql, transformed_data)
    
    conn.commit()
    cursor.close()
    conn.close()

# 2. Définition du DAG
with DAG(
    dag_id='dag_etl_postgres_complet',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False
) as dag:

    task_etl = PythonOperator(
        task_id='extraire_transformer_charger',
        python_callable=etl_process
    )