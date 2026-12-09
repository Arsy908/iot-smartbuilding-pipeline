#!/bin/bash
# =============================================================================
# Role & hak akses (least privilege). Password diambil dari environment (.env)
#   etl_writer    : dipakai Spark/Airflow untuk menulis data
#   readonly_user : dipakai Grafana & FastAPI (hanya SELECT)
#   airflow       : pemilik database metadata Airflow
# =============================================================================
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;

    CREATE ROLE etl_writer LOGIN PASSWORD '${PG_ETL_PASSWORD}';
    CREATE ROLE readonly_user LOGIN PASSWORD '${PG_READONLY_PASSWORD}';

    GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO etl_writer, readonly_user;
    GRANT USAGE ON SCHEMA realtime, dwh, ops TO etl_writer, readonly_user;

    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA realtime, dwh, ops TO etl_writer;
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA realtime, dwh, ops TO etl_writer;
    GRANT SELECT ON ALL TABLES IN SCHEMA realtime, dwh, ops TO readonly_user;

    ALTER DEFAULT PRIVILEGES IN SCHEMA realtime, dwh, ops GRANT SELECT ON TABLES TO readonly_user;
    ALTER DEFAULT PRIVILEGES IN SCHEMA realtime, dwh, ops GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO etl_writer;

    CREATE ROLE airflow LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
    CREATE DATABASE airflow OWNER airflow;
EOSQL

echo "Roles created: etl_writer, readonly_user, airflow"
