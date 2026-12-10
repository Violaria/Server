CREATE TABLE jobBindings (
    jobId TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    binding TEXT NOT NULL
);
CREATE TABLE jobInteractions (
    jobId TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    sequence INTEGER NOT NULL CHECK(sequence > 0),
    actor TEXT NOT NULL,
    preview TEXT NOT NULL,
    receipt TEXT
);
