-- db/init.sql
-- Runs as superuser on first container start.
-- The radar role and issue_radar database are created by Docker via env vars.
-- This script ensures the role has the correct password and the database is owned by radar.
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'radar') THEN
    CREATE ROLE radar WITH LOGIN PASSWORD 'radar123';
  END IF;
END
$$;

-- Grant all privileges on the database to radar
GRANT ALL PRIVILEGES ON DATABASE issue_radar TO radar;
