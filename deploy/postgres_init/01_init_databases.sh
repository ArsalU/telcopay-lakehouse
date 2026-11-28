#!/bin/bash
set -e

# Creates both telcopay_oltp and dagster_metadata if not already existing
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    SELECT 'CREATE DATABASE telcopay_oltp' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'telcopay_oltp')\gexec
    SELECT 'CREATE DATABASE dagster_metadata' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'dagster_metadata')\gexec
    GRANT ALL PRIVILEGES ON DATABASE telcopay_oltp TO "$POSTGRES_USER";
    GRANT ALL PRIVILEGES ON DATABASE dagster_metadata TO "$POSTGRES_USER";
EOSQL
