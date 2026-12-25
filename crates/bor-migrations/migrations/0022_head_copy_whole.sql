-- Whether a head says this database holds its partition whole, accounts
-- included (spec M2 3.3, 4.2 step 5; `copy_whole` a candidate name): an
-- account placed writes no entry, so a head at its last move's close can
-- have lost what the move copied and read the same. Set by the copy's last
-- commit and by a let-go within one database; cleared by a copy's first act
-- and by a let-go toward another database. Asked only of a head whose
-- partition the record holds a close for, and at that close.
ALTER TABLE book_partition_head
    ADD COLUMN copy_whole boolean NOT NULL DEFAULT false;
-- The heads there before the mark: one open here with an entry or an
-- account is where its partition is written. An open one with neither is as
-- its database was made, and says nothing; nor does one let go.
UPDATE book_partition_head AS head
   SET copy_whole = true
 WHERE state = 'open'
   AND (sequence > 0
        OR EXISTS (SELECT 1 FROM book_account AS account
                    WHERE account.partition = head.partition));
