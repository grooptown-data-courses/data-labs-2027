-- Runs once, on the very first start of the container (empty volume), as the superuser "isep".
-- "isep" is the ADMIN of this throw-away lab database (POSTGRES_USER of the image = a superuser).
-- "student" is an ordinary role with NO privilege at all: Lab 1, question 3.10, grants it only
-- what it needs (least privilege, Lecture 4b). Local lab only: never reuse these passwords.
--
-- Already started the container before this file existed? Run it once by hand (idempotent):
--   docker compose exec db psql -U isep -d isep -f /labs/db/init/01-student-role.sql
-- Native install: \i '<your path>/labs-2027/db/init/01-student-role.sql' as the postgres superuser.
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'student') THEN
    CREATE ROLE student LOGIN PASSWORD 'student'
      NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
  END IF;
END $$;
