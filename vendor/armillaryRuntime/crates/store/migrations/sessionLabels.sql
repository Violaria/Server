-- The name and the tags an operator gives a Session.
ALTER TABLE sessions ADD COLUMN name TEXT;
ALTER TABLE sessions ADD COLUMN tags TEXT;
