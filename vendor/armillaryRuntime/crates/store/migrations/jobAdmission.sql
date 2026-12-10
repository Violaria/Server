-- Why a queued Job waits; meaningful only while the Job is queued.
ALTER TABLE jobs ADD COLUMN admission TEXT;
CREATE TRIGGER jobAdmissionClearedOnStateChange
AFTER UPDATE OF state ON jobs
WHEN NEW.state <> 'queued' AND NEW.admission IS NOT NULL
BEGIN
    UPDATE jobs SET admission = NULL WHERE id = NEW.id;
END;
