-- pg_load_velib.sql — loads the SAME raw Vélib' JSON files into PostgreSQL as JSONB (contrast box of the MongoDB lab).
-- Run automatically by the `postgres` service (profile pg) of docker-compose.yml on its first start
-- (files in /docker-entrypoint-initdb.d run as the superuser, which pg_read_file needs).
-- Result: raw_poll(file, doc jsonb) = one row per poll FILE, the document stored as is;
--         raw_station_information(doc jsonb); view status = the flattened poll (like velib.status in MongoDB).

CREATE TABLE raw_poll (file text PRIMARY KEY, doc jsonb NOT NULL);
CREATE TABLE raw_unreadable (file text PRIMARY KEY, error text);
CREATE TABLE raw_station_information (doc jsonb NOT NULL);

DO $$
DECLARE
  root constant text := '/data/raw/stationfeed';
  d text; f text;
BEGIN
  FOR d IN SELECT x FROM pg_ls_dir(root || '/station_information') x LOOP
    INSERT INTO raw_station_information
      SELECT pg_read_file(root || '/station_information/' || d || '/station_information.json')::jsonb;
  END LOOP;
  FOR d IN SELECT x FROM pg_ls_dir(root || '/station_status') x ORDER BY 1 LOOP
    FOR f IN SELECT x FROM pg_ls_dir(root || '/station_status/' || d) x WHERE x LIKE '%.json' ORDER BY 1 LOOP
      BEGIN
        INSERT INTO raw_poll VALUES (f, pg_read_file(root || '/station_status/' || d || '/' || f)::jsonb);
      EXCEPTION WHEN invalid_text_representation THEN          -- truncated JSON file
        INSERT INTO raw_unreadable VALUES (f, SQLERRM);
      END;
    END LOOP;
  END LOOP;
END $$;

-- Reference data, flattened
CREATE VIEW stations AS
SELECT (s->>'station_id')::bigint AS station_id, s->>'name' AS name, (s->>'capacity')::int AS capacity,
       (s->>'lat')::float8 AS lat, (s->>'lon')::float8 AS lon
FROM raw_station_information r, jsonb_array_elements(r.doc->'data'->'stations') AS s;

-- One row per (poll file, station): the JSON array is unnested at query time (like $unwind)
CREATE VIEW status AS
SELECT r.file AS source_file,
       to_timestamp((r.doc->>'lastUpdatedOther')::bigint) AS polled_at,
       (s->>'station_id')::bigint AS station_id,
       (s->>'num_bikes_available')::int AS num_bikes_available,
       (s->>'num_docks_available')::int AS num_docks_available,
       (s->>'is_renting')::int = 1 AS is_renting,
       s->'num_bikes_available_types' AS bike_types
FROM raw_poll r, jsonb_array_elements(r.doc->'data'->'stations') AS s;

-- A GIN index on the whole document: supports containment (@>) and jsonpath (@?, @@) queries
CREATE INDEX raw_poll_doc_gin ON raw_poll USING gin (doc jsonb_path_ops);
ANALYZE raw_poll;
