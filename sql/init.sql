-- Layers of the warehouse. Tables come in later phases.
CREATE SCHEMA IF NOT EXISTS raw;      -- data exactly as it arrived
CREATE SCHEMA IF NOT EXISTS audit;    -- pipeline runs, rejected rows (Phase 1-2)
CREATE SCHEMA IF NOT EXISTS staging;  -- cleaned views (dbt, Phase 4)
CREATE SCHEMA IF NOT EXISTS marts;    -- star schema for BI (dbt, Phase 4)

-- Separate database for Airflow metadata (Phase 5)
CREATE DATABASE airflow;
