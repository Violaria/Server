-- Older Jobs retain the recovery and settlement policy of the executor that accepted them.
ALTER TABLE Jobs ADD COLUMN ExecutionClass TEXT NOT NULL DEFAULT 'Task'
    CHECK (ExecutionClass IN ('Task', 'Capability', 'Workflow'));
UPDATE Jobs SET ExecutionClass = 'Workflow' WHERE Kind = 'escapement';
UPDATE Jobs SET ExecutionClass = 'Capability' WHERE Kind IN ('capability', 'mediaRender');
