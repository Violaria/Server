-- An anonymous Session is hidden from lists and deleted when it closes.
ALTER TABLE sessions ADD COLUMN anonymous INTEGER NOT NULL DEFAULT 0 CHECK (anonymous IN (0,1));
