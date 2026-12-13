-- The token's generation on every head the book keeps (spec M2 3.1, 3.3;
-- the CTO's check of 2026-12-13): each partition's head and each writer
-- group's row hold (generation, epoch), compared in that order. 0 is
-- absent: the migrate's seed stamps the record's generation on every row
-- still at 0 (2.5), and a takeover raises both parts.
ALTER TABLE book_partition_head
    ADD COLUMN generation integer NOT NULL DEFAULT 0 CHECK (generation >= 0);
ALTER TABLE book_writer_group
    ADD COLUMN generation integer NOT NULL DEFAULT 0 CHECK (generation >= 0);
-- Each takeover is a token's, not an epoch's: after a raise of the
-- generation the record can answer an epoch again at the next one (6.4),
-- and each raise keeps its own row (2.4). Rows before this are at 0.
ALTER TABLE book_writer_took_over
    ADD COLUMN generation integer NOT NULL DEFAULT 0 CHECK (generation >= 0),
    DROP CONSTRAINT book_writer_took_over_pkey,
    ADD CONSTRAINT book_writer_took_over_pkey PRIMARY KEY (generation, epoch);
