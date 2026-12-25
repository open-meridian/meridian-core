-- A head a move let go is a state of the head, not an epoch (spec M2 3.3,
-- 4.2 step 2; `let-go` a candidate name, M2 11): it admits nothing, under
-- any token, and keeps the token it was under. Before, a move wrote the
-- head's epoch -1 (a pointer), which lost that token.
ALTER TABLE book_partition_head
    ADD COLUMN state text NOT NULL DEFAULT 'open' CHECK (state IN ('open', 'let-go'));
-- Each v31 pointer head, let go at its sequence. Its epoch is left as it is:
-- no v32 migration rewrites what the record's seed reads (M2 2.5), and the
-- seed reads the state, so a v31 move caught between its pointer and its
-- open still stops it by name.
UPDATE book_partition_head SET state = 'let-go' WHERE epoch = -1;
