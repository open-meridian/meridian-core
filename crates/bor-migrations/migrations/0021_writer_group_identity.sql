-- A token is good in a database only on the identity it was made good on
-- (spec M2 3.3, 4.6). The identity is kept on the writer group's own row,
-- written by the raise with the token: `book_writer_group` for a group past
-- the first, the `control` head for group 0 (migration 0010).
ALTER TABLE book_writer_group
    ADD COLUMN database_identity text NOT NULL DEFAULT '';
-- A control head that keeps none is known by the identity this migration
-- runs on, as a first look kept it. A later group's row is left at '': its
-- writer takes its seat again at its next start, and writes it.
UPDATE book_partition_head
   SET database_identity = CASE WHEN pg_is_in_recovery() THEN ''
       ELSE (SELECT system_identifier FROM pg_control_system())::text || '/'
            || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8) END
 WHERE partition = 'control' AND database_identity = '';
