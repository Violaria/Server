ALTER TABLE Sessions ADD COLUMN MessageMode TEXT NOT NULL DEFAULT 'Wake' CHECK (MessageMode IN ('Wake','Hold','Off'));
