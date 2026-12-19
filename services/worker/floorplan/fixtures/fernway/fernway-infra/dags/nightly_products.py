from airflow.providers.postgres.hooks.postgres import PostgresHook


def load_products():
    hook = PostgresHook(postgres_conn_id="fernway-db")
    hook.run("INSERT INTO product (id, name) SELECT id, name FROM staging_products")
