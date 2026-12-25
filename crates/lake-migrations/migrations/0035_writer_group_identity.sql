-- A token is good in a database only on the identity it was made good on
-- (spec M2 3.3, 4.6). The identity is kept on the writer group's own row,
-- written by the raise with the token: the `control` head for group 0 in
-- database 0 (migration 0016), `lake_writer_group` for every other group,
-- and for group 0 in a database past the first, whose `control` head the
-- group that leads it writes.
ALTER TABLE lake_writer_group
    ADD COLUMN database_identity text NOT NULL DEFAULT '';
-- A control head that keeps none is known by the identity this migration
-- runs on, as a first look kept it. A later group's row is left at '': its
-- writer takes its seat again at its next start, and writes it.
UPDATE lake_change_head
   SET database_identity = CASE WHEN pg_is_in_recovery() THEN ''
       ELSE (SELECT system_identifier FROM pg_control_system())::text || '/'
            || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8) END
 WHERE partition = 'control' AND database_identity = '';
