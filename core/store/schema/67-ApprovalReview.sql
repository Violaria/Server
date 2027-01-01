-- Give existing pending requests a full interval on upgrade. Reconnecting
-- reads the same request. Replacing its preview creates a new approval.
ALTER TABLE ExecutionApprovals ADD COLUMN RequestedMs INTEGER;
UPDATE ExecutionApprovals SET RequestedMs=CAST(unixepoch('subsec')*1000 AS INTEGER) WHERE State='Pending';
CREATE TRIGGER StampPendingApproval AFTER INSERT ON ExecutionApprovals
WHEN NEW.State='Pending'
BEGIN
    UPDATE ExecutionApprovals SET RequestedMs=CAST(unixepoch('subsec')*1000 AS INTEGER) WHERE Id=NEW.Id;
END;
