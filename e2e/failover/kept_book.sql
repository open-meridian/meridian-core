-- What one database of the book holds of the write driver's accounts, a key
-- to a line: `<key>|home` where this database serves the key's account,
-- `<key>|left` where the row is a copy a move left behind, never read.
--
-- An account is served here where its row here (book_account) names a
-- partition this database writes: its head here written, and not one a move
-- let go. Never by the row's own `partition`: a move between databases
-- copies each row as it is, labelled with the partition it was written
-- under, so that label says nothing of where the account is now (PR 257,
-- run 51527790962: 2,650 keys of an account moved into a database that had
-- let its old partition go were read as lost). A source that closed the
-- account toward another database's partition names that partition in its
-- row, whose head there was never written: its rows are copies from then
-- on, and never count for a target that lost them.
--
-- What this read can miss, and what it can find missing that is not:
-- - a source left open and written after a move home failed (a head left
--   written behind the move's pointers, for good: `Spread::follow_owner`'s
--   words in crates/bor/src/spread.rs) counts its copies `home`, and where
--   two databases both serve an account a loss in one is hidden by the
--   other;
-- - each database is read on its own, so an account between its close in
--   one and its open in another, or opened between the two reads, is at
--   home in neither for that read: run.py reads a loss again before it
--   fails the run (`kept_read_again`).
--
-- {table} and {key}: book_order and order_id, book_placement and
-- placement_id (run.py's KEPT_SQL; crates/bor/tests/postgres/kept.rs reads
-- this file against the book's own moves).
select r.{key} || '|' || case when exists (
           select 1 from book_account a join book_partition_head h on h.partition = a.partition
            where a.account_id = r.account_id and h.sequence > 0 and h.state <> 'let-go')
       then 'home' else 'left' end
  from {table} r where r.account_id like 'ACC-DRIVE-%'
