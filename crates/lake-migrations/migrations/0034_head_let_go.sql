-- A range's row a move let go is a state of the row, not an epoch (spec M2
-- 3.3, 4.2 step 2; `let-go` a candidate name, M2 11), as the book's head
-- (bor 0020): it admits nothing, under any token, and keeps the token it
-- was under. Before, a move wrote the row's epoch -1 (a pointer), which
-- lost that token.
ALTER TABLE lake_partition
    ADD COLUMN state text NOT NULL DEFAULT 'open' CHECK (state IN ('open', 'let-go'));
-- Each v31 pointer row, let go at its head. Its epoch is left as it is: no
-- v32 migration rewrites what the record's seed reads (M2 2.5), and the
-- seed reads the state.
UPDATE lake_partition SET state = 'let-go' WHERE epoch = -1;
