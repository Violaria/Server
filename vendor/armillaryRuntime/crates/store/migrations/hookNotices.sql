-- The notice of the hook that asked for the approval.
ALTER TABLE approvals ADD COLUMN hook TEXT;
ALTER TABLE agentApprovals ADD COLUMN hook TEXT;
ALTER TABLE workflowApprovals ADD COLUMN hook TEXT;
