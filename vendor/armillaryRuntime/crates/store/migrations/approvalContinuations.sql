CREATE TABLE runApprovalTurns (
  runId TEXT PRIMARY KEY REFERENCES runs(id),
  callId TEXT NOT NULL,
  calls TEXT NOT NULL,
  snapshot TEXT NOT NULL,
  needsWorker INTEGER NOT NULL DEFAULT 0 CHECK(needsWorker IN (0,1))
);
DROP INDEX runApprovalCall;
CREATE UNIQUE INDEX runApprovalCall ON executionApprovals(runId,callId) WHERE ownerKind='run' AND state!='expired';
DROP INDEX agentApprovalCall;
CREATE UNIQUE INDEX agentApprovalCall ON executionApprovals(agentId,executionId,callId,epoch) WHERE ownerKind='agent' AND state!='expired';

DROP INDEX workflowApprovalCall;
CREATE UNIQUE INDEX workflowApprovalCall ON executionApprovals(jobId,stepPath,callId,attempt) WHERE ownerKind='workflow' AND state!='expired';

CREATE VIEW unresolvedToolAttempts AS
  SELECT 'run' AS ownerKind, runId AS ownerId, callId, intent AS request, NULL AS sequence
  FROM calls WHERE dispatchRunId IS NOT NULL AND result IS NULL AND effect='reconcile'
  UNION ALL
  SELECT 'agent',executionId,id,request,sequence FROM agentActivities
  WHERE kind='tool' AND dispatched=1 AND result IS NULL AND sideEffect!='none'
  UNION ALL
  SELECT 'workflow',jobId,id,request,sequence FROM workflowActivities
  WHERE kind='tool' AND dispatched=1 AND result IS NULL AND sideEffect!='none';

CREATE VIEW recoverableApprovalTurns AS
  SELECT t.runId,r.sessionId FROM runApprovalTurns t
  JOIN runs r ON r.id=t.runId JOIN sessions s ON s.id=r.sessionId
  WHERE r.state IN ('queued','running','awaitingPermission') AND s.state IN ('active','paused','pausing')
    AND EXISTS(SELECT 1 FROM approvals a WHERE a.runId=t.runId AND a.callId=t.callId AND a.state!='expired')
    AND NOT EXISTS(SELECT 1 FROM runCancelIntents c WHERE c.runId=t.runId)
    AND NOT EXISTS(SELECT 1 FROM calls c WHERE c.runId=t.runId AND c.dispatchRunId IS NOT NULL AND c.result IS NULL)
    AND NOT EXISTS(SELECT 1 FROM budgetSamples b WHERE b.owner='run:'||t.runId AND b.outputTokens IS NULL);

CREATE TABLE agentApprovalTurns (
  executionId TEXT PRIMARY KEY REFERENCES agentExecutions(id) ON DELETE CASCADE,
  callId TEXT NOT NULL,
  calls TEXT NOT NULL,
  snapshot TEXT NOT NULL
);
