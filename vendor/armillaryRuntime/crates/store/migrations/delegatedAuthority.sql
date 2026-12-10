ALTER TABLE modelCalls ADD COLUMN authority TEXT;
ALTER TABLE modelCalls ADD COLUMN admittedAccess TEXT;
ALTER TABLE agentExecutions ADD COLUMN authority TEXT;
ALTER TABLE agentExecutions ADD COLUMN admittedAccess TEXT;
ALTER TABLE sessionInputs ADD COLUMN authority TEXT;
ALTER TABLE sessionInputs ADD COLUMN admittedAccess TEXT;
ALTER TABLE sessionCrons ADD COLUMN authority TEXT;
ALTER TABLE sessionCrons ADD COLUMN admittedAccess TEXT;
