-- Freeze the quota owner while the Session still exists. Historical calls without
-- a surviving owner keep NULL. Their per-attempt reservations remain authoritative.
ALTER TABLE gatewayCalls ADD COLUMN accountingPrincipal TEXT;
CREATE VIEW gatewayCallPrincipals AS
SELECT c.id, CASE json_extract(c.body,'$.spec.intent.owner.kind')
    WHEN 'client' THEN json_extract(c.body,'$.spec.intent.owner.principalId')
    ELSE s.principalId END AS principalId
FROM gatewayCalls c LEFT JOIN sessions s ON s.id=json_extract(c.body,'$.spec.intent.owner.sessionId');
CREATE TRIGGER captureGatewayPrincipal AFTER INSERT ON gatewayCalls BEGIN
    UPDATE gatewayCalls SET accountingPrincipal=(SELECT principalId FROM gatewayCallPrincipals WHERE id=NEW.id) WHERE id=NEW.id;
END;

-- Reuse authoritative activity rows so that a retried settlement cannot charge twice.
-- Links through runBudgetLinks also cover a Run reattached to an earlier account.
CREATE INDEX budgetRunsByAccount ON runBudgetLinks(accountId,runId);
CREATE VIEW workflowAccountSamples AS
SELECT l.accountId,j.id AS jobId,a.stepPath,a.id AS reservationId,
       a.reservedTokens,a.outputTokens,1 AS turns
FROM runBudgetLinks l JOIN jobs j ON j.runId=l.runId
JOIN workflowActivities a ON a.jobId=j.id WHERE a.kind='model'
UNION ALL
SELECT l.accountId,j.id,s.workflowStep,s.id,s.reservedTokens,s.outputTokens,0
FROM runBudgetLinks l JOIN jobs j ON j.runId=l.runId
JOIN modelSelectorSamples s ON s.workflowJob=j.id WHERE s.released=0;

-- A running or unresolved Job retains admission. A parked workflow gives it up.
CREATE TABLE jobExecutionPermits (
    jobId TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    resourceGroup TEXT,
    capacity INTEGER,
    CHECK ((resourceGroup IS NULL AND capacity IS NULL) OR
           (resourceGroup IS NOT NULL AND capacity IS NOT NULL AND capacity>0))
);
INSERT INTO jobExecutionPermits(jobId,resourceGroup,capacity)
SELECT id, CASE WHEN kind IN ('mediaRender','capability') THEN json_extract(preview,'$.job.prepared.instance.resourceGroup') END,
    CASE WHEN kind IN ('mediaRender','capability') THEN json_extract(preview,'$.job.prepared.instance.maxConcurrency') END
FROM jobs WHERE state IN ('running','reconcileRequired');
CREATE TRIGGER releaseJobExecutionPermit AFTER UPDATE OF state ON jobs
WHEN NEW.state NOT IN ('running','reconcileRequired')
BEGIN DELETE FROM jobExecutionPermits WHERE jobId=NEW.id; END;

-- Capture the account chain at acceptance so that removing a Job or Session
-- cannot reassign its bill. Prefixes of Run, Agent and summary accounts are the
-- identifiers already used by budgetSamples and budgetHolds.
CREATE VIEW gatewayAccountOrigins(callId,accountId) AS
SELECT c.id, CASE json_extract(c.body,'$.spec.intent.owner.kind')
    WHEN 'agent' THEN 'agent:'||json_extract(c.body,'$.spec.intent.owner.executionId')
    ELSE l.accountId END
FROM gatewayCalls c LEFT JOIN jobs j ON json_extract(c.body,'$.spec.intent.owner.kind') IN ('workflow','job') AND j.id=json_extract(c.body,'$.spec.intent.owner.jobId')
LEFT JOIN runBudgetLinks l ON l.runId=coalesce(j.runId,json_extract(c.body,'$.spec.intent.owner.runId'));
CREATE TABLE gatewayAccountingOwners (
    callId TEXT NOT NULL REFERENCES gatewayCalls(id) ON DELETE CASCADE,
    accountId TEXT NOT NULL,
    PRIMARY KEY(callId,accountId)
);
CREATE INDEX gatewayAccountingOwner ON gatewayAccountingOwners(accountId,callId);
-- Restrict recursion to the new call. Backfill by invoking the same capture for
-- each old call once. No execution budget or usage row is rewritten.
CREATE TRIGGER captureGatewayAccounting AFTER UPDATE OF accountingPrincipal ON gatewayCalls
WHEN json_extract(NEW.body,'$.spec.intent.owner.kind') <> 'anonymous'
BEGIN
    INSERT INTO gatewayAccountingOwners
    WITH RECURSIVE chain(accountId) AS (
        SELECT accountId FROM gatewayAccountOrigins WHERE callId=NEW.id AND accountId IS NOT NULL
        UNION SELECT h.parentAccount FROM chain JOIN budgetHolds h ON h.childAccount=chain.accountId
    )
    SELECT NEW.id,accountId FROM chain
    UNION SELECT NEW.id,'principal:'||NEW.accountingPrincipal WHERE NEW.accountingPrincipal IS NOT NULL
    UNION SELECT NEW.id,'session:'||json_extract(NEW.body,'$.spec.intent.owner.sessionId') WHERE json_extract(NEW.body,'$.spec.intent.owner.sessionId') IS NOT NULL
    UNION SELECT NEW.id,'job:'||json_extract(NEW.body,'$.spec.intent.owner.jobId') WHERE json_extract(NEW.body,'$.spec.intent.owner.kind') IN ('workflow','job')
    UNION SELECT NEW.id,'workflowStep:'||json_array(json_extract(NEW.body,'$.spec.intent.owner.jobId'),json_extract(NEW.body,'$.spec.intent.owner.stepId')) WHERE json_extract(NEW.body,'$.spec.intent.owner.kind')='workflow';
END;
UPDATE gatewayCalls AS c SET accountingPrincipal=(SELECT principalId FROM gatewayCallPrincipals WHERE id=c.id);
CREATE VIEW executionUsageFacts AS
SELECT o.accountId,a.id AS attemptId,a.state,f.metric,f.unit,f.currency,f.quantity,f.provenance,f.includedIn
FROM gatewayAccountingOwners o JOIN gatewayAttempts a ON a.callId=o.callId
LEFT JOIN gatewayUsageFacts f ON f.attemptId=a.id;
