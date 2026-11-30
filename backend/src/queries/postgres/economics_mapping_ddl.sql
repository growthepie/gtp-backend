-- Economics mapping: Postgres is the source of truth (replaces economics_da/economics_mapping.yml in gtp-dna).
-- Run once before the first migration. Idempotent.
-- Needs the table owner / an admin role (the app user in backend/.env has no CREATE on schema public).
-- Afterwards grant the app user access to the new log table, e.g.:
--   GRANT SELECT, INSERT ON public.sys_economics_mapping_log TO <app_user>;
--   GRANT USAGE ON SEQUENCE public.sys_economics_mapping_log_id_seq TO <app_user>;
--   (the app user already has SELECT/INSERT/UPDATE/DELETE on sys_economics_mapping, but ALTER needs the owner)
--
-- sys_economics_mapping keeps its existing shape so all SQL readers stay unchanged:
--   * da_layer values: da_ethereum_calldata (yml: l1), da_ethereum_blobs (beacon), da_celestia (celestia), eigenda (eigenda)
--   * 'NA' sentinel instead of NULL in the key columns (namespace, from_address, to_address, method)
-- New nullable columns carry what used to live only in the YAML.

ALTER TABLE public.sys_economics_mapping
    ADD COLUMN IF NOT EXISTS comment     text,
    ADD COLUMN IF NOT EXISTS start_block bigint,
    ADD COLUMN IF NOT EXISTS end_block   bigint,
    ADD COLUMN IF NOT EXISTS source      varchar,       -- 'migration' | 'agent' | 'manual'
    ADD COLUMN IF NOT EXISTS updated_at  timestamptz DEFAULT now();

-- Append-only change history (replaces git history of the YAML). Written with raw INSERTs only.
CREATE TABLE IF NOT EXISTS public.sys_economics_mapping_log (
    id           bigserial PRIMARY KEY,
    changed_at   timestamptz NOT NULL DEFAULT now(),
    action       varchar NOT NULL,   -- add | update | delete | dune_sync | alert
    source       varchar NOT NULL,   -- migration | agent | manual | detector | sync
    origin_key   varchar,
    da_layer     varchar,
    from_address varchar,
    to_address   varchar,
    method       varchar,
    namespace    varchar,
    reason       text,
    payload      jsonb
);

CREATE INDEX IF NOT EXISTS sys_economics_mapping_log_changed_at_idx ON public.sys_economics_mapping_log (changed_at);
CREATE INDEX IF NOT EXISTS sys_economics_mapping_log_action_idx ON public.sys_economics_mapping_log (action, changed_at);
