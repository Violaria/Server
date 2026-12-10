-- The store runs this step in one transaction. Historical payloads retain their original bytes.
DROP TRIGGER "attentionReconcile";
DROP VIEW "executionUsageFacts";
DROP TRIGGER "captureGatewayAccounting";
DROP INDEX "gatewayAccountingOwner";
DROP VIEW "gatewayAccountOrigins";
DROP TRIGGER "releaseJobExecutionPermit";
DROP VIEW "workflowAccountSamples";
DROP INDEX "budgetRunsByAccount";
DROP TRIGGER "captureGatewayPrincipal";
DROP VIEW "gatewayCallPrincipals";
DROP VIEW "recoverableApprovalTurns";
DROP VIEW "unresolvedToolAttempts";
DROP INDEX "workflowApprovalCall";
DROP INDEX "agentApprovalCall";
DROP INDEX "runApprovalCall";
DROP INDEX "workflowWaitDeadlines";
DROP TRIGGER "attentionApprovalDeleted";
DROP TRIGGER "attentionApprovalChanged";
DROP TRIGGER "attentionApprovalWritten";
DROP VIEW "workflowApprovals";
DROP VIEW "agentApprovals";
DROP VIEW "approvals";
DROP INDEX "sessionApprovalState";
DROP VIEW "memoryGenerationChunks";
DROP INDEX "memoryIndexChunksId";
DROP INDEX "memoryIndexChunksSource";
DROP INDEX "memoryGenerationsLineage";
DROP INDEX "permissionRulesByWorkspace";
DROP INDEX "agentCompactionAttemptsAgent";
DROP INDEX "agentCompactionsAgent";
DROP INDEX "recipeMembersFamily";
DROP INDEX "worktreeHolder";
DROP INDEX "worktreeLiveName";
DROP TRIGGER "jobAdmissionClearedOnStateChange";
DROP TRIGGER "attentionSessionChanged";
DROP TRIGGER "attentionSelectionAnchored";
DROP TRIGGER "attentionSelectionChanged";
DROP TRIGGER "attentionSelectionWritten";
DROP TRIGGER "attentionCronDeleted";
DROP TRIGGER "attentionCronChanged";
DROP TRIGGER "attentionCronWritten";
DROP TRIGGER "attentionFireDeleted";
DROP TRIGGER "attentionFireChanged";
DROP TRIGGER "attentionFireWritten";
DROP TRIGGER "attentionJobDeleted";
DROP TRIGGER "attentionJobChanged";
DROP TRIGGER "attentionJobWritten";
DROP TRIGGER "attentionExecutionDeleted";
DROP TRIGGER "attentionExecutionChanged";
DROP TRIGGER "attentionExecutionWritten";
DROP TRIGGER "attentionRunDeleted";
DROP TRIGGER "attentionRunChanged";
DROP TRIGGER "attentionRunInserted";
DROP VIEW "attentionDesired";
DROP VIEW "attentionSessions";
DROP INDEX "attentionItemsBySession";
DROP INDEX "principalKeysByPrincipal";
DROP INDEX "modelCallsByPrincipal";
DROP INDEX "summaryProgramActive";
DROP INDEX "gatewayRemoteIdentity";
DROP INDEX "selectorAttemptIdentity";
DROP INDEX "selectorWorkflow";
DROP INDEX "selectorAccount";
DROP INDEX "researchSessionRequests";
DROP INDEX "gatewayQuotaScope";
DROP INDEX "gatewayAttemptState";
DROP INDEX "gatewayAttemptTime";
DROP INDEX "gatewayCallOwnerRun";
DROP INDEX "memoryFederationSubmission";
DROP INDEX "memoryCaptureOrigin";
DROP INDEX "memoryCaptureSpace";
DROP INDEX "memoryCaptureReady";
DROP INDEX "memoryQueryGeneration";
DROP INDEX "memoryQueryQueue";
DROP INDEX "memoryGenerationsReady";
DROP INDEX "memorySourceChangesSpace";
DROP INDEX "agentNotificationRecipient";
DROP INDEX "budgetSampleOwner";
DROP INDEX "budgetChildOwner";
DROP INDEX "agentActivityOwner";
DROP INDEX "agentInboxOwner";
DROP INDEX "agentMessageOwner";
DROP INDEX "agentExecutionOwner";
DROP INDEX "oneActiveAgentExecution";
DROP INDEX "automaticCompactionSession";
DROP INDEX "automaticCompactionRun";
DROP INDEX "contextCompactionsSession";
DROP INDEX "sessionCronDue";
DROP INDEX "inputCronPending";
DROP INDEX "pendingSessionInputs";
DROP INDEX "triggerPending";
DROP INDEX "triggerDue";
DROP INDEX "sessionJobs";
DROP INDEX "messageRun";
DROP INDEX "messageSession";
DROP INDEX "eventSessionKind";
DROP INDEX "oneActiveRun";
ALTER TABLE "configs" RENAME TO "Migration32_configs";
ALTER TABLE "Migration32_configs" RENAME TO "Configs";
ALTER TABLE "Configs" RENAME COLUMN "kind" TO "Kind";
ALTER TABLE "Configs" RENAME COLUMN "id" TO "Id";
ALTER TABLE "Configs" RENAME COLUMN "revision" TO "Revision";
ALTER TABLE "Configs" RENAME COLUMN "body" TO "Body";
ALTER TABLE "sessions" RENAME TO "Migration32_sessions";
ALTER TABLE "Migration32_sessions" RENAME TO "Sessions";
ALTER TABLE "Sessions" RENAME COLUMN "id" TO "Id";
ALTER TABLE "Sessions" RENAME COLUMN "state" TO "State";
ALTER TABLE "Sessions" RENAME COLUMN "workspaceId" TO "WorkspaceId";
ALTER TABLE "Sessions" RENAME COLUMN "snapshot" TO "Snapshot";
ALTER TABLE "Sessions" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "Sessions" RENAME COLUMN "seq" TO "Seq";
ALTER TABLE "Sessions" RENAME COLUMN "retainedAfter" TO "RetainedAfter";
ALTER TABLE "Sessions" RENAME COLUMN "lifetime" TO "Lifetime";
ALTER TABLE "Sessions" RENAME COLUMN "model" TO "Model";
ALTER TABLE "Sessions" RENAME COLUMN "controls" TO "Controls";
ALTER TABLE "Sessions" RENAME COLUMN "principalId" TO "PrincipalId";
ALTER TABLE "Sessions" RENAME COLUMN "worktreeId" TO "WorktreeId";
ALTER TABLE "Sessions" RENAME COLUMN "archived" TO "Archived";
ALTER TABLE "Sessions" RENAME COLUMN "anonymous" TO "Anonymous";
ALTER TABLE "Sessions" RENAME COLUMN "name" TO "Name";
ALTER TABLE "Sessions" RENAME COLUMN "tags" TO "Tags";
ALTER TABLE "runs" RENAME TO "Migration32_runs";
ALTER TABLE "Migration32_runs" RENAME TO "Runs";
ALTER TABLE "Runs" RENAME COLUMN "id" TO "Id";
ALTER TABLE "Runs" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "Runs" RENAME COLUMN "state" TO "State";
ALTER TABLE "Runs" RENAME COLUMN "request" TO "Request";
ALTER TABLE "Runs" RENAME COLUMN "snapshot" TO "Snapshot";
ALTER TABLE "Runs" RENAME COLUMN "error" TO "Error";
ALTER TABLE "Runs" RENAME COLUMN "idemKey" TO "IdemKey";
ALTER TABLE "Runs" RENAME COLUMN "requestHash" TO "RequestHash";
ALTER TABLE "Runs" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "Runs" RENAME COLUMN "settings" TO "Settings";
ALTER TABLE "Runs" RENAME COLUMN "actor" TO "Actor";
ALTER TABLE "Runs" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "Runs" RENAME COLUMN "admittedAccess" TO "AdmittedAccess";
ALTER TABLE "events" RENAME TO "Migration32_events";
ALTER TABLE "Migration32_events" RENAME TO "Events";
ALTER TABLE "Events" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "Events" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "Events" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "Events" RENAME COLUMN "callId" TO "CallId";
ALTER TABLE "Events" RENAME COLUMN "kind" TO "Kind";
ALTER TABLE "Events" RENAME COLUMN "payload" TO "Payload";
ALTER TABLE "Events" RENAME COLUMN "actor" TO "Actor";
ALTER TABLE "messages" RENAME TO "Migration32_messages";
ALTER TABLE "Migration32_messages" RENAME TO "Messages";
ALTER TABLE "Messages" RENAME COLUMN "ordinal" TO "Ordinal";
ALTER TABLE "Messages" RENAME COLUMN "id" TO "Id";
ALTER TABLE "Messages" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "Messages" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "Messages" RENAME COLUMN "body" TO "Body";
ALTER TABLE "calls" RENAME TO "Migration32_calls";
ALTER TABLE "Migration32_calls" RENAME TO "Calls";
ALTER TABLE "Calls" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "Calls" RENAME COLUMN "callId" TO "CallId";
ALTER TABLE "Calls" RENAME COLUMN "intent" TO "Intent";
ALTER TABLE "Calls" RENAME COLUMN "effect" TO "Effect";
ALTER TABLE "Calls" RENAME COLUMN "result" TO "Result";
ALTER TABLE "Calls" RENAME COLUMN "capture" TO "Capture";
ALTER TABLE "Calls" RENAME COLUMN "dispatchRunId" TO "DispatchRunId";
ALTER TABLE "Calls" RENAME COLUMN "outcomeUnknown" TO "OutcomeUnknown";
ALTER TABLE "checkpoints" RENAME TO "Migration32_checkpoints";
ALTER TABLE "Migration32_checkpoints" RENAME TO "Checkpoints";
ALTER TABLE "Checkpoints" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "Checkpoints" RENAME COLUMN "label" TO "Label";
ALTER TABLE "Checkpoints" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "Checkpoints" RENAME COLUMN "snapshot" TO "Snapshot";
ALTER TABLE "jobs" RENAME TO "Migration32_jobs";
ALTER TABLE "Migration32_jobs" RENAME TO "Jobs";
ALTER TABLE "Jobs" RENAME COLUMN "ordinal" TO "Ordinal";
ALTER TABLE "Jobs" RENAME COLUMN "id" TO "Id";
ALTER TABLE "Jobs" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "Jobs" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "Jobs" RENAME COLUMN "callId" TO "CallId";
ALTER TABLE "Jobs" RENAME COLUMN "kind" TO "Kind";
ALTER TABLE "Jobs" RENAME COLUMN "state" TO "State";
ALTER TABLE "Jobs" RENAME COLUMN "preview" TO "Preview";
ALTER TABLE "Jobs" RENAME COLUMN "outcome" TO "Outcome";
ALTER TABLE "Jobs" RENAME COLUMN "error" TO "Error";
ALTER TABLE "Jobs" RENAME COLUMN "note" TO "Note";
ALTER TABLE "Jobs" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "Jobs" RENAME COLUMN "updatedAt" TO "UpdatedAt";
ALTER TABLE "Jobs" RENAME COLUMN "outputCursor" TO "OutputCursor";
ALTER TABLE "Jobs" RENAME COLUMN "outputBytes" TO "OutputBytes";
ALTER TABLE "Jobs" RENAME COLUMN "outputTruncated" TO "OutputTruncated";
ALTER TABLE "Jobs" RENAME COLUMN "cancelRequested" TO "CancelRequested";
ALTER TABLE "Jobs" RENAME COLUMN "admission" TO "Admission";
ALTER TABLE "jobOutput" RENAME TO "Migration32_jobOutput";
ALTER TABLE "Migration32_jobOutput" RENAME TO "JobOutput";
ALTER TABLE "JobOutput" RENAME COLUMN "jobId" TO "JobId";
ALTER TABLE "JobOutput" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "JobOutput" RENAME COLUMN "stream" TO "Stream";
ALTER TABLE "JobOutput" RENAME COLUMN "text" TO "Text";
ALTER TABLE "workflowActivities" RENAME TO "Migration32_workflowActivities";
ALTER TABLE "Migration32_workflowActivities" RENAME TO "WorkflowActivities";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "jobId" TO "JobId";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "stepPath" TO "StepPath";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "id" TO "Id";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "kind" TO "Kind";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "state" TO "State";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "attempt" TO "Attempt";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "request" TO "Request";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "result" TO "Result";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "reservedTokens" TO "ReservedTokens";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "outputTokens" TO "OutputTokens";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "startedAt" TO "StartedAt";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "updatedAt" TO "UpdatedAt";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "sideEffect" TO "SideEffect";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "preview" TO "Preview";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "dispatched" TO "Dispatched";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "approvalId" TO "ApprovalId";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "reconciliationNote" TO "ReconciliationNote";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "modelDeadlineMs" TO "ModelDeadlineMs";
ALTER TABLE "WorkflowActivities" RENAME COLUMN "capture" TO "Capture";
ALTER TABLE "workflowMessages" RENAME TO "Migration32_workflowMessages";
ALTER TABLE "Migration32_workflowMessages" RENAME TO "WorkflowMessages";
ALTER TABLE "WorkflowMessages" RENAME COLUMN "ordinal" TO "Ordinal";
ALTER TABLE "WorkflowMessages" RENAME COLUMN "jobId" TO "JobId";
ALTER TABLE "WorkflowMessages" RENAME COLUMN "stepPath" TO "StepPath";
ALTER TABLE "WorkflowMessages" RENAME COLUMN "id" TO "Id";
ALTER TABLE "WorkflowMessages" RENAME COLUMN "body" TO "Body";
ALTER TABLE "workflowSteps" RENAME TO "Migration32_workflowSteps";
ALTER TABLE "Migration32_workflowSteps" RENAME TO "WorkflowSteps";
ALTER TABLE "WorkflowSteps" RENAME COLUMN "jobId" TO "JobId";
ALTER TABLE "WorkflowSteps" RENAME COLUMN "nodeId" TO "NodeId";
ALTER TABLE "WorkflowSteps" RENAME COLUMN "stepPath" TO "StepPath";
ALTER TABLE "WorkflowSteps" RENAME COLUMN "attempt" TO "Attempt";
ALTER TABLE "WorkflowSteps" RENAME COLUMN "state" TO "State";
ALTER TABLE "WorkflowSteps" RENAME COLUMN "input" TO "Input";
ALTER TABLE "WorkflowSteps" RENAME COLUMN "output" TO "Output";
ALTER TABLE "WorkflowSteps" RENAME COLUMN "error" TO "Error";
ALTER TABLE "WorkflowSteps" RENAME COLUMN "startedAt" TO "StartedAt";
ALTER TABLE "WorkflowSteps" RENAME COLUMN "updatedAt" TO "UpdatedAt";
ALTER TABLE "WorkflowSteps" RENAME COLUMN "retry" TO "Retry";
ALTER TABLE "triggers" RENAME TO "Migration32_triggers";
ALTER TABLE "Migration32_triggers" RENAME TO "Triggers";
ALTER TABLE "Triggers" RENAME COLUMN "id" TO "Id";
ALTER TABLE "Triggers" RENAME COLUMN "revision" TO "Revision";
ALTER TABLE "Triggers" RENAME COLUMN "version" TO "Version";
ALTER TABLE "Triggers" RENAME COLUMN "state" TO "State";
ALTER TABLE "Triggers" RENAME COLUMN "nextNominalMs" TO "NextNominalMs";
ALTER TABLE "Triggers" RENAME COLUMN "nextDueMs" TO "NextDueMs";
ALTER TABLE "Triggers" RENAME COLUMN "error" TO "Error";
ALTER TABLE "Triggers" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "Triggers" RENAME COLUMN "updatedAt" TO "UpdatedAt";
ALTER TABLE "Triggers" RENAME COLUMN "principalId" TO "PrincipalId";
ALTER TABLE "triggerDefinitions" RENAME TO "Migration32_triggerDefinitions";
ALTER TABLE "Migration32_triggerDefinitions" RENAME TO "TriggerDefinitions";
ALTER TABLE "TriggerDefinitions" RENAME COLUMN "triggerId" TO "TriggerId";
ALTER TABLE "TriggerDefinitions" RENAME COLUMN "revision" TO "Revision";
ALTER TABLE "TriggerDefinitions" RENAME COLUMN "body" TO "Body";
ALTER TABLE "TriggerDefinitions" RENAME COLUMN "dependencyDigest" TO "DependencyDigest";
ALTER TABLE "TriggerDefinitions" RENAME COLUMN "tzdbVersion" TO "TzdbVersion";
ALTER TABLE "TriggerDefinitions" RENAME COLUMN "publisher" TO "Publisher";
ALTER TABLE "triggerFires" RENAME TO "Migration32_triggerFires";
ALTER TABLE "Migration32_triggerFires" RENAME TO "TriggerFires";
ALTER TABLE "TriggerFires" RENAME COLUMN "ordinal" TO "Ordinal";
ALTER TABLE "TriggerFires" RENAME COLUMN "id" TO "Id";
ALTER TABLE "TriggerFires" RENAME COLUMN "triggerId" TO "TriggerId";
ALTER TABLE "TriggerFires" RENAME COLUMN "revision" TO "Revision";
ALTER TABLE "TriggerFires" RENAME COLUMN "occurrenceKey" TO "OccurrenceKey";
ALTER TABLE "TriggerFires" RENAME COLUMN "requestHash" TO "RequestHash";
ALTER TABLE "TriggerFires" RENAME COLUMN "payload" TO "Payload";
ALTER TABLE "TriggerFires" RENAME COLUMN "state" TO "State";
ALTER TABLE "TriggerFires" RENAME COLUMN "nominalMs" TO "NominalMs";
ALTER TABLE "TriggerFires" RENAME COLUMN "sessionKey" TO "SessionKey";
ALTER TABLE "TriggerFires" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "TriggerFires" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "TriggerFires" RENAME COLUMN "error" TO "Error";
ALTER TABLE "TriggerFires" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "TriggerFires" RENAME COLUMN "updatedAt" TO "UpdatedAt";
ALTER TABLE "sessionInputs" RENAME TO "Migration32_sessionInputs";
ALTER TABLE "Migration32_sessionInputs" RENAME TO "SessionInputs";
ALTER TABLE "SessionInputs" RENAME COLUMN "ordinal" TO "Ordinal";
ALTER TABLE "SessionInputs" RENAME COLUMN "id" TO "Id";
ALTER TABLE "SessionInputs" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "SessionInputs" RENAME COLUMN "idemKey" TO "IdemKey";
ALTER TABLE "SessionInputs" RENAME COLUMN "request" TO "Request";
ALTER TABLE "SessionInputs" RENAME COLUMN "state" TO "State";
ALTER TABLE "SessionInputs" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "SessionInputs" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "SessionInputs" RENAME COLUMN "messageId" TO "MessageId";
ALTER TABLE "SessionInputs" RENAME COLUMN "source" TO "Source";
ALTER TABLE "SessionInputs" RENAME COLUMN "actor" TO "Actor";
ALTER TABLE "SessionInputs" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "SessionInputs" RENAME COLUMN "admittedAccess" TO "AdmittedAccess";
ALTER TABLE "inputQueueBlocks" RENAME TO "Migration32_inputQueueBlocks";
ALTER TABLE "Migration32_inputQueueBlocks" RENAME TO "InputQueueBlocks";
ALTER TABLE "InputQueueBlocks" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "InputQueueBlocks" RENAME COLUMN "reason" TO "Reason";
ALTER TABLE "sessionCrons" RENAME TO "Migration32_sessionCrons";
ALTER TABLE "Migration32_sessionCrons" RENAME TO "SessionCrons";
ALTER TABLE "SessionCrons" RENAME COLUMN "ordinal" TO "Ordinal";
ALTER TABLE "SessionCrons" RENAME COLUMN "id" TO "Id";
ALTER TABLE "SessionCrons" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "SessionCrons" RENAME COLUMN "idemKey" TO "IdemKey";
ALTER TABLE "SessionCrons" RENAME COLUMN "request" TO "Request";
ALTER TABLE "SessionCrons" RENAME COLUMN "state" TO "State";
ALTER TABLE "SessionCrons" RENAME COLUMN "recurring" TO "Recurring";
ALTER TABLE "SessionCrons" RENAME COLUMN "durable" TO "Durable";
ALTER TABLE "SessionCrons" RENAME COLUMN "fold" TO "Fold";
ALTER TABLE "SessionCrons" RENAME COLUMN "expiresMs" TO "ExpiresMs";
ALTER TABLE "SessionCrons" RENAME COLUMN "createdMs" TO "CreatedMs";
ALTER TABLE "SessionCrons" RENAME COLUMN "nextMs" TO "NextMs";
ALTER TABLE "SessionCrons" RENAME COLUMN "lastFiredMs" TO "LastFiredMs";
ALTER TABLE "SessionCrons" RENAME COLUMN "lastInputId" TO "LastInputId";
ALTER TABLE "SessionCrons" RENAME COLUMN "decision" TO "Decision";
ALTER TABLE "SessionCrons" RENAME COLUMN "error" TO "Error";
ALTER TABLE "SessionCrons" RENAME COLUMN "tzdbVersion" TO "TzdbVersion";
ALTER TABLE "SessionCrons" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "SessionCrons" RENAME COLUMN "admittedAccess" TO "AdmittedAccess";
ALTER TABLE "sessionCronFires" RENAME TO "Migration32_sessionCronFires";
ALTER TABLE "Migration32_sessionCronFires" RENAME TO "SessionCronFires";
ALTER TABLE "SessionCronFires" RENAME COLUMN "ordinal" TO "Ordinal";
ALTER TABLE "SessionCronFires" RENAME COLUMN "id" TO "Id";
ALTER TABLE "SessionCronFires" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "SessionCronFires" RENAME COLUMN "taskId" TO "TaskId";
ALTER TABLE "SessionCronFires" RENAME COLUMN "nominalMs" TO "NominalMs";
ALTER TABLE "SessionCronFires" RENAME COLUMN "acceptedMs" TO "AcceptedMs";
ALTER TABLE "SessionCronFires" RENAME COLUMN "inputId" TO "InputId";
ALTER TABLE "runCancelIntents" RENAME TO "Migration32_runCancelIntents";
ALTER TABLE "Migration32_runCancelIntents" RENAME TO "RunCancelIntents";
ALTER TABLE "RunCancelIntents" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "contextCompactions" RENAME TO "Migration32_contextCompactions";
ALTER TABLE "Migration32_contextCompactions" RENAME TO "ContextCompactions";
ALTER TABLE "ContextCompactions" RENAME COLUMN "ordinal" TO "Ordinal";
ALTER TABLE "ContextCompactions" RENAME COLUMN "id" TO "Id";
ALTER TABLE "ContextCompactions" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "ContextCompactions" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "ContextCompactions" RENAME COLUMN "throughOrdinal" TO "ThroughOrdinal";
ALTER TABLE "ContextCompactions" RENAME COLUMN "body" TO "Body";
ALTER TABLE "automaticCompactionAttempts" RENAME TO "Migration32_automaticCompactionAttempts";
ALTER TABLE "Migration32_automaticCompactionAttempts" RENAME TO "AutomaticCompactionAttempts";
ALTER TABLE "AutomaticCompactionAttempts" RENAME COLUMN "ordinal" TO "Ordinal";
ALTER TABLE "AutomaticCompactionAttempts" RENAME COLUMN "id" TO "Id";
ALTER TABLE "AutomaticCompactionAttempts" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "AutomaticCompactionAttempts" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "AutomaticCompactionAttempts" RENAME COLUMN "state" TO "State";
ALTER TABLE "AutomaticCompactionAttempts" RENAME COLUMN "body" TO "Body";
ALTER TABLE "automaticCompactionState" RENAME TO "Migration32_automaticCompactionState";
ALTER TABLE "Migration32_automaticCompactionState" RENAME TO "AutomaticCompactionState";
ALTER TABLE "AutomaticCompactionState" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "AutomaticCompactionState" RENAME COLUMN "consecutiveFailures" TO "ConsecutiveFailures";
ALTER TABLE "memoryDocuments" RENAME TO "Migration32_memoryDocuments";
ALTER TABLE "Migration32_memoryDocuments" RENAME TO "MemoryDocuments";
ALTER TABLE "MemoryDocuments" RENAME COLUMN "namespace" TO "Namespace";
ALTER TABLE "MemoryDocuments" RENAME COLUMN "path" TO "Path";
ALTER TABLE "MemoryDocuments" RENAME COLUMN "revision" TO "Revision";
ALTER TABLE "MemoryDocuments" RENAME COLUMN "bytes" TO "Bytes";
ALTER TABLE "MemoryDocuments" RENAME COLUMN "body" TO "Body";
ALTER TABLE "memoryReceipts" RENAME TO "Migration32_memoryReceipts";
ALTER TABLE "Migration32_memoryReceipts" RENAME TO "MemoryReceipts";
ALTER TABLE "MemoryReceipts" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "MemoryReceipts" RENAME COLUMN "callId" TO "CallId";
ALTER TABLE "MemoryReceipts" RENAME COLUMN "requestHash" TO "RequestHash";
ALTER TABLE "MemoryReceipts" RENAME COLUMN "body" TO "Body";
ALTER TABLE "agents" RENAME TO "Migration32_agents";
ALTER TABLE "Migration32_agents" RENAME TO "Agents";
ALTER TABLE "Agents" RENAME COLUMN "id" TO "Id";
ALTER TABLE "Agents" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "Agents" RENAME COLUMN "parentAgentId" TO "ParentAgentId";
ALTER TABLE "Agents" RENAME COLUMN "name" TO "Name";
ALTER TABLE "Agents" RENAME COLUMN "body" TO "Body";
ALTER TABLE "Agents" RENAME COLUMN "snapshot" TO "Snapshot";
ALTER TABLE "agentExecutions" RENAME TO "Migration32_agentExecutions";
ALTER TABLE "Migration32_agentExecutions" RENAME TO "AgentExecutions";
ALTER TABLE "AgentExecutions" RENAME COLUMN "ordinal" TO "Ordinal";
ALTER TABLE "AgentExecutions" RENAME COLUMN "id" TO "Id";
ALTER TABLE "AgentExecutions" RENAME COLUMN "agentId" TO "AgentId";
ALTER TABLE "AgentExecutions" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "AgentExecutions" RENAME COLUMN "state" TO "State";
ALTER TABLE "AgentExecutions" RENAME COLUMN "originKind" TO "OriginKind";
ALTER TABLE "AgentExecutions" RENAME COLUMN "originId" TO "OriginId";
ALTER TABLE "AgentExecutions" RENAME COLUMN "body" TO "Body";
ALTER TABLE "AgentExecutions" RENAME COLUMN "epoch" TO "Epoch";
ALTER TABLE "AgentExecutions" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "AgentExecutions" RENAME COLUMN "admittedAccess" TO "AdmittedAccess";
ALTER TABLE "agentAcceptances" RENAME TO "Migration32_agentAcceptances";
ALTER TABLE "Migration32_agentAcceptances" RENAME TO "AgentAcceptances";
ALTER TABLE "AgentAcceptances" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "AgentAcceptances" RENAME COLUMN "idemKey" TO "IdemKey";
ALTER TABLE "AgentAcceptances" RENAME COLUMN "requestHash" TO "RequestHash";
ALTER TABLE "AgentAcceptances" RENAME COLUMN "body" TO "Body";
ALTER TABLE "agentBudgetAccounts" RENAME TO "Migration32_agentBudgetAccounts";
ALTER TABLE "Migration32_agentBudgetAccounts" RENAME TO "AgentBudgetAccounts";
ALTER TABLE "AgentBudgetAccounts" RENAME COLUMN "id" TO "Id";
ALTER TABLE "AgentBudgetAccounts" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "AgentBudgetAccounts" RENAME COLUMN "limitTokens" TO "LimitTokens";
ALTER TABLE "AgentBudgetAccounts" RENAME COLUMN "ownTokens" TO "OwnTokens";
ALTER TABLE "AgentBudgetAccounts" RENAME COLUMN "reservedTokens" TO "ReservedTokens";
ALTER TABLE "AgentBudgetAccounts" RENAME COLUMN "delegatedTokens" TO "DelegatedTokens";
ALTER TABLE "AgentBudgetAccounts" RENAME COLUMN "turns" TO "Turns";
ALTER TABLE "AgentBudgetAccounts" RENAME COLUMN "deadlineAt" TO "DeadlineAt";
ALTER TABLE "AgentBudgetAccounts" RENAME COLUMN "maxTurns" TO "MaxTurns";
ALTER TABLE "AgentBudgetAccounts" RENAME COLUMN "closed" TO "Closed";
ALTER TABLE "agentMessages" RENAME TO "Migration32_agentMessages";
ALTER TABLE "Migration32_agentMessages" RENAME TO "AgentMessages";
ALTER TABLE "AgentMessages" RENAME COLUMN "ordinal" TO "Ordinal";
ALTER TABLE "AgentMessages" RENAME COLUMN "agentId" TO "AgentId";
ALTER TABLE "AgentMessages" RENAME COLUMN "executionId" TO "ExecutionId";
ALTER TABLE "AgentMessages" RENAME COLUMN "id" TO "Id";
ALTER TABLE "AgentMessages" RENAME COLUMN "body" TO "Body";
ALTER TABLE "agentInbox" RENAME TO "Migration32_agentInbox";
ALTER TABLE "Migration32_agentInbox" RENAME TO "AgentInbox";
ALTER TABLE "AgentInbox" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "AgentInbox" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "AgentInbox" RENAME COLUMN "agentId" TO "AgentId";
ALTER TABLE "AgentInbox" RENAME COLUMN "id" TO "Id";
ALTER TABLE "AgentInbox" RENAME COLUMN "idemKey" TO "IdemKey";
ALTER TABLE "AgentInbox" RENAME COLUMN "requestHash" TO "RequestHash";
ALTER TABLE "AgentInbox" RENAME COLUMN "bytes" TO "Bytes";
ALTER TABLE "AgentInbox" RENAME COLUMN "state" TO "State";
ALTER TABLE "AgentInbox" RENAME COLUMN "body" TO "Body";
ALTER TABLE "agentActivities" RENAME TO "Migration32_agentActivities";
ALTER TABLE "Migration32_agentActivities" RENAME TO "AgentActivities";
ALTER TABLE "AgentActivities" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "AgentActivities" RENAME COLUMN "agentId" TO "AgentId";
ALTER TABLE "AgentActivities" RENAME COLUMN "executionId" TO "ExecutionId";
ALTER TABLE "AgentActivities" RENAME COLUMN "id" TO "Id";
ALTER TABLE "AgentActivities" RENAME COLUMN "kind" TO "Kind";
ALTER TABLE "AgentActivities" RENAME COLUMN "state" TO "State";
ALTER TABLE "AgentActivities" RENAME COLUMN "attempt" TO "Attempt";
ALTER TABLE "AgentActivities" RENAME COLUMN "request" TO "Request";
ALTER TABLE "AgentActivities" RENAME COLUMN "result" TO "Result";
ALTER TABLE "AgentActivities" RENAME COLUMN "reservedTokens" TO "ReservedTokens";
ALTER TABLE "AgentActivities" RENAME COLUMN "outputTokens" TO "OutputTokens";
ALTER TABLE "AgentActivities" RENAME COLUMN "startedAt" TO "StartedAt";
ALTER TABLE "AgentActivities" RENAME COLUMN "updatedAt" TO "UpdatedAt";
ALTER TABLE "AgentActivities" RENAME COLUMN "sideEffect" TO "SideEffect";
ALTER TABLE "AgentActivities" RENAME COLUMN "preview" TO "Preview";
ALTER TABLE "AgentActivities" RENAME COLUMN "dispatched" TO "Dispatched";
ALTER TABLE "AgentActivities" RENAME COLUMN "approvalId" TO "ApprovalId";
ALTER TABLE "AgentActivities" RENAME COLUMN "reconciliationNote" TO "ReconciliationNote";
ALTER TABLE "AgentActivities" RENAME COLUMN "capture" TO "Capture";
ALTER TABLE "budgetHolds" RENAME TO "Migration32_budgetHolds";
ALTER TABLE "Migration32_budgetHolds" RENAME TO "BudgetHolds";
ALTER TABLE "BudgetHolds" RENAME COLUMN "childAccount" TO "ChildAccount";
ALTER TABLE "BudgetHolds" RENAME COLUMN "parentAccount" TO "ParentAccount";
ALTER TABLE "BudgetHolds" RENAME COLUMN "allowance" TO "Allowance";
ALTER TABLE "BudgetHolds" RENAME COLUMN "settled" TO "Settled";
ALTER TABLE "runBudgetLinks" RENAME TO "Migration32_runBudgetLinks";
ALTER TABLE "Migration32_runBudgetLinks" RENAME TO "RunBudgetLinks";
ALTER TABLE "RunBudgetLinks" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "RunBudgetLinks" RENAME COLUMN "accountId" TO "AccountId";
ALTER TABLE "budgetSamples" RENAME TO "Migration32_budgetSamples";
ALTER TABLE "Migration32_budgetSamples" RENAME TO "BudgetSamples";
ALTER TABLE "BudgetSamples" RENAME COLUMN "accountId" TO "AccountId";
ALTER TABLE "BudgetSamples" RENAME COLUMN "id" TO "Id";
ALTER TABLE "BudgetSamples" RENAME COLUMN "owner" TO "Owner";
ALTER TABLE "BudgetSamples" RENAME COLUMN "kind" TO "Kind";
ALTER TABLE "BudgetSamples" RENAME COLUMN "reservedTokens" TO "ReservedTokens";
ALTER TABLE "BudgetSamples" RENAME COLUMN "outputTokens" TO "OutputTokens";
ALTER TABLE "BudgetSamples" RENAME COLUMN "resultDigest" TO "ResultDigest";
ALTER TABLE "agentNotifications" RENAME TO "Migration32_agentNotifications";
ALTER TABLE "Migration32_agentNotifications" RENAME TO "AgentNotifications";
ALTER TABLE "AgentNotifications" RENAME COLUMN "executionId" TO "ExecutionId";
ALTER TABLE "AgentNotifications" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "AgentNotifications" RENAME COLUMN "originKind" TO "OriginKind";
ALTER TABLE "AgentNotifications" RENAME COLUMN "originId" TO "OriginId";
ALTER TABLE "AgentNotifications" RENAME COLUMN "body" TO "Body";
ALTER TABLE "AgentNotifications" RENAME COLUMN "consumed" TO "Consumed";
ALTER TABLE "agentControls" RENAME TO "Migration32_agentControls";
ALTER TABLE "Migration32_agentControls" RENAME TO "AgentControls";
ALTER TABLE "AgentControls" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "AgentControls" RENAME COLUMN "idemKey" TO "IdemKey";
ALTER TABLE "AgentControls" RENAME COLUMN "requestHash" TO "RequestHash";
ALTER TABLE "AgentControls" RENAME COLUMN "body" TO "Body";
ALTER TABLE "agentStopIntents" RENAME TO "Migration32_agentStopIntents";
ALTER TABLE "Migration32_agentStopIntents" RENAME TO "AgentStopIntents";
ALTER TABLE "AgentStopIntents" RENAME COLUMN "executionId" TO "ExecutionId";
ALTER TABLE "memorySourceHeads" RENAME TO "Migration32_memorySourceHeads";
ALTER TABLE "Migration32_memorySourceHeads" RENAME TO "MemorySourceHeads";
ALTER TABLE "MemorySourceHeads" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "MemorySourceHeads" RENAME COLUMN "spaceId" TO "SpaceId";
ALTER TABLE "MemorySourceHeads" RENAME COLUMN "sourceId" TO "SourceId";
ALTER TABLE "MemorySourceHeads" RENAME COLUMN "revision" TO "Revision";
ALTER TABLE "MemorySourceHeads" RENAME COLUMN "epoch" TO "Epoch";
ALTER TABLE "MemorySourceHeads" RENAME COLUMN "deleted" TO "Deleted";
ALTER TABLE "memorySourceVersions" RENAME TO "Migration32_memorySourceVersions";
ALTER TABLE "Migration32_memorySourceVersions" RENAME TO "MemorySourceVersions";
ALTER TABLE "MemorySourceVersions" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "MemorySourceVersions" RENAME COLUMN "spaceId" TO "SpaceId";
ALTER TABLE "MemorySourceVersions" RENAME COLUMN "sourceId" TO "SourceId";
ALTER TABLE "MemorySourceVersions" RENAME COLUMN "revision" TO "Revision";
ALTER TABLE "MemorySourceVersions" RENAME COLUMN "bytes" TO "Bytes";
ALTER TABLE "MemorySourceVersions" RENAME COLUMN "body" TO "Body";
ALTER TABLE "MemorySourceVersions" RENAME COLUMN "content" TO "Content";
ALTER TABLE "memorySourceReceipts" RENAME TO "Migration32_memorySourceReceipts";
ALTER TABLE "Migration32_memorySourceReceipts" RENAME TO "MemorySourceReceipts";
ALTER TABLE "MemorySourceReceipts" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "MemorySourceReceipts" RENAME COLUMN "spaceId" TO "SpaceId";
ALTER TABLE "MemorySourceReceipts" RENAME COLUMN "operationId" TO "OperationId";
ALTER TABLE "MemorySourceReceipts" RENAME COLUMN "requestHash" TO "RequestHash";
ALTER TABLE "MemorySourceReceipts" RENAME COLUMN "sourceId" TO "SourceId";
ALTER TABLE "MemorySourceReceipts" RENAME COLUMN "revision" TO "Revision";
ALTER TABLE "memoryBackfillReceipts" RENAME TO "Migration32_memoryBackfillReceipts";
ALTER TABLE "Migration32_memoryBackfillReceipts" RENAME TO "MemoryBackfillReceipts";
ALTER TABLE "MemoryBackfillReceipts" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "MemoryBackfillReceipts" RENAME COLUMN "spaceId" TO "SpaceId";
ALTER TABLE "MemoryBackfillReceipts" RENAME COLUMN "operationId" TO "OperationId";
ALTER TABLE "MemoryBackfillReceipts" RENAME COLUMN "requestHash" TO "RequestHash";
ALTER TABLE "MemoryBackfillReceipts" RENAME COLUMN "body" TO "Body";
ALTER TABLE "memorySourceChanges" RENAME TO "Migration32_memorySourceChanges";
ALTER TABLE "Migration32_memorySourceChanges" RENAME TO "MemorySourceChanges";
ALTER TABLE "MemorySourceChanges" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "MemorySourceChanges" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "MemorySourceChanges" RENAME COLUMN "spaceId" TO "SpaceId";
ALTER TABLE "MemorySourceChanges" RENAME COLUMN "sourceId" TO "SourceId";
ALTER TABLE "MemorySourceChanges" RENAME COLUMN "revision" TO "Revision";
ALTER TABLE "memoryGenerations" RENAME TO "Migration32_memoryGenerations";
ALTER TABLE "Migration32_memoryGenerations" RENAME TO "MemoryGenerations";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "id" TO "Id";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "spaceId" TO "SpaceId";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "workspaceId" TO "WorkspaceId";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "archive" TO "Archive";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "target" TO "Target";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "embedding" TO "Embedding";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "watermark" TO "Watermark";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "operationId" TO "OperationId";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "requestHash" TO "RequestHash";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "state" TO "State";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "attempt" TO "Attempt";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "leaseEpoch" TO "LeaseEpoch";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "leaseUntil" TO "LeaseUntil";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "errorCode" TO "ErrorCode";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "snapshot" TO "Snapshot";
ALTER TABLE "MemoryGenerations" RENAME COLUMN "lineage" TO "Lineage";
ALTER TABLE "memoryIndexSpaces" RENAME TO "Migration32_memoryIndexSpaces";
ALTER TABLE "Migration32_memoryIndexSpaces" RENAME TO "MemoryIndexSpaces";
ALTER TABLE "MemoryIndexSpaces" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "MemoryIndexSpaces" RENAME COLUMN "spaceId" TO "SpaceId";
ALTER TABLE "MemoryIndexSpaces" RENAME COLUMN "desired" TO "Desired";
ALTER TABLE "MemoryIndexSpaces" RENAME COLUMN "published" TO "Published";
ALTER TABLE "memoryGenerationSources" RENAME TO "Migration32_memoryGenerationSources";
ALTER TABLE "Migration32_memoryGenerationSources" RENAME TO "MemoryGenerationSources";
ALTER TABLE "MemoryGenerationSources" RENAME COLUMN "generationId" TO "GenerationId";
ALTER TABLE "MemoryGenerationSources" RENAME COLUMN "sourceId" TO "SourceId";
ALTER TABLE "MemoryGenerationSources" RENAME COLUMN "source" TO "Source";
ALTER TABLE "MemoryGenerationSources" RENAME COLUMN "prepared" TO "Prepared";
ALTER TABLE "memoryQueries" RENAME TO "Migration32_memoryQueries";
ALTER TABLE "Migration32_memoryQueries" RENAME TO "MemoryQueries";
ALTER TABLE "MemoryQueries" RENAME COLUMN "id" TO "Id";
ALTER TABLE "MemoryQueries" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "MemoryQueries" RENAME COLUMN "spaceId" TO "SpaceId";
ALTER TABLE "MemoryQueries" RENAME COLUMN "workspaceId" TO "WorkspaceId";
ALTER TABLE "MemoryQueries" RENAME COLUMN "archive" TO "Archive";
ALTER TABLE "MemoryQueries" RENAME COLUMN "request" TO "Request";
ALTER TABLE "MemoryQueries" RENAME COLUMN "operationId" TO "OperationId";
ALTER TABLE "MemoryQueries" RENAME COLUMN "requestHash" TO "RequestHash";
ALTER TABLE "MemoryQueries" RENAME COLUMN "generationId" TO "GenerationId";
ALTER TABLE "MemoryQueries" RENAME COLUMN "generation" TO "Generation";
ALTER TABLE "MemoryQueries" RENAME COLUMN "reranker" TO "Reranker";
ALTER TABLE "MemoryQueries" RENAME COLUMN "sourceWatermark" TO "SourceWatermark";
ALTER TABLE "MemoryQueries" RENAME COLUMN "state" TO "State";
ALTER TABLE "MemoryQueries" RENAME COLUMN "attempt" TO "Attempt";
ALTER TABLE "MemoryQueries" RENAME COLUMN "leaseEpoch" TO "LeaseEpoch";
ALTER TABLE "MemoryQueries" RENAME COLUMN "leaseUntil" TO "LeaseUntil";
ALTER TABLE "MemoryQueries" RENAME COLUMN "inFlight" TO "InFlight";
ALTER TABLE "MemoryQueries" RENAME COLUMN "errorCode" TO "ErrorCode";
ALTER TABLE "MemoryQueries" RENAME COLUMN "receipt" TO "Receipt";
ALTER TABLE "memoryQueryCheckpoints" RENAME TO "Migration32_memoryQueryCheckpoints";
ALTER TABLE "Migration32_memoryQueryCheckpoints" RENAME TO "MemoryQueryCheckpoints";
ALTER TABLE "MemoryQueryCheckpoints" RENAME COLUMN "queryId" TO "QueryId";
ALTER TABLE "MemoryQueryCheckpoints" RENAME COLUMN "stage" TO "Stage";
ALTER TABLE "MemoryQueryCheckpoints" RENAME COLUMN "body" TO "Body";
ALTER TABLE "memoryIndexRetirements" RENAME TO "Migration32_memoryIndexRetirements";
ALTER TABLE "Migration32_memoryIndexRetirements" RENAME TO "MemoryIndexRetirements";
ALTER TABLE "MemoryIndexRetirements" RENAME COLUMN "generationId" TO "GenerationId";
ALTER TABLE "MemoryIndexRetirements" RENAME COLUMN "state" TO "State";
ALTER TABLE "MemoryIndexRetirements" RENAME COLUMN "attempt" TO "Attempt";
ALTER TABLE "MemoryIndexRetirements" RENAME COLUMN "leaseEpoch" TO "LeaseEpoch";
ALTER TABLE "MemoryIndexRetirements" RENAME COLUMN "leaseUntil" TO "LeaseUntil";
ALTER TABLE "MemoryIndexRetirements" RENAME COLUMN "errorCode" TO "ErrorCode";
ALTER TABLE "memoryCaptures" RENAME TO "Migration32_memoryCaptures";
ALTER TABLE "Migration32_memoryCaptures" RENAME TO "MemoryCaptures";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "id" TO "Id";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "spaceId" TO "SpaceId";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "sourceId" TO "SourceId";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "workspaceId" TO "WorkspaceId";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "archive" TO "Archive";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "policy" TO "Policy";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "provenance" TO "Provenance";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "originSession" TO "OriginSession";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "originRun" TO "OriginRun";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "originKind" TO "OriginKind";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "originRecord" TO "OriginRecord";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "originBlock" TO "OriginBlock";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "messageId" TO "MessageId";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "blockIndex" TO "BlockIndex";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "callRunId" TO "CallRunId";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "callId" TO "CallId";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "state" TO "State";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "attempt" TO "Attempt";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "leaseEpoch" TO "LeaseEpoch";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "leaseUntil" TO "LeaseUntil";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "nextAttemptAt" TO "NextAttemptAt";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "errorCode" TO "ErrorCode";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "source" TO "Source";
ALTER TABLE "MemoryCaptures" RENAME COLUMN "scopedInput" TO "ScopedInput";
ALTER TABLE "memoryPrivateContexts" RENAME TO "Migration32_memoryPrivateContexts";
ALTER TABLE "Migration32_memoryPrivateContexts" RENAME TO "MemoryPrivateContexts";
ALTER TABLE "MemoryPrivateContexts" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "MemoryPrivateContexts" RENAME COLUMN "ownerKey" TO "OwnerKey";
ALTER TABLE "MemoryPrivateContexts" RENAME COLUMN "body" TO "Body";
ALTER TABLE "memoryPrivateBindings" RENAME TO "Migration32_memoryPrivateBindings";
ALTER TABLE "Migration32_memoryPrivateBindings" RENAME TO "MemoryPrivateBindings";
ALTER TABLE "MemoryPrivateBindings" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "MemoryPrivateBindings" RENAME COLUMN "ownerKey" TO "OwnerKey";
ALTER TABLE "MemoryPrivateBindings" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "MemoryPrivateBindings" RENAME COLUMN "kind" TO "Kind";
ALTER TABLE "MemoryPrivateBindings" RENAME COLUMN "ownerId" TO "OwnerId";
ALTER TABLE "MemoryPrivateBindings" RENAME COLUMN "ownerPath" TO "OwnerPath";
ALTER TABLE "MemoryPrivateBindings" RENAME COLUMN "snapshot" TO "Snapshot";
ALTER TABLE "MemoryPrivateBindings" RENAME COLUMN "memoryDigest" TO "MemoryDigest";
ALTER TABLE "memorySigningIdentity" RENAME TO "Migration32_memorySigningIdentity";
ALTER TABLE "Migration32_memorySigningIdentity" RENAME TO "MemorySigningIdentity";
ALTER TABLE "MemorySigningIdentity" RENAME COLUMN "singleton" TO "Singleton";
ALTER TABLE "MemorySigningIdentity" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "MemorySigningIdentity" RENAME COLUMN "key" TO "Key";
ALTER TABLE "memoryFederationGrants" RENAME TO "Migration32_memoryFederationGrants";
ALTER TABLE "Migration32_memoryFederationGrants" RENAME TO "MemoryFederationGrants";
ALTER TABLE "MemoryFederationGrants" RENAME COLUMN "id" TO "Id";
ALTER TABLE "MemoryFederationGrants" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "MemoryFederationGrants" RENAME COLUMN "spaceId" TO "SpaceId";
ALTER TABLE "MemoryFederationGrants" RENAME COLUMN "workspaceId" TO "WorkspaceId";
ALTER TABLE "MemoryFederationGrants" RENAME COLUMN "archive" TO "Archive";
ALTER TABLE "MemoryFederationGrants" RENAME COLUMN "operationId" TO "OperationId";
ALTER TABLE "MemoryFederationGrants" RENAME COLUMN "requestHash" TO "RequestHash";
ALTER TABLE "MemoryFederationGrants" RENAME COLUMN "body" TO "Body";
ALTER TABLE "MemoryFederationGrants" RENAME COLUMN "kind" TO "Kind";
ALTER TABLE "MemoryFederationGrants" RENAME COLUMN "mode" TO "Mode";
ALTER TABLE "MemoryFederationGrants" RENAME COLUMN "state" TO "State";
ALTER TABLE "MemoryFederationGrants" RENAME COLUMN "revision" TO "Revision";
ALTER TABLE "MemoryFederationGrants" RENAME COLUMN "latestSequence" TO "LatestSequence";
ALTER TABLE "MemoryFederationGrants" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "MemoryFederationGrants" RENAME COLUMN "submissionKey" TO "SubmissionKey";
ALTER TABLE "MemoryFederationGrants" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "memoryFederationPackets" RENAME TO "Migration32_memoryFederationPackets";
ALTER TABLE "Migration32_memoryFederationPackets" RENAME TO "MemoryFederationPackets";
ALTER TABLE "MemoryFederationPackets" RENAME COLUMN "grantId" TO "GrantId";
ALTER TABLE "MemoryFederationPackets" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "MemoryFederationPackets" RENAME COLUMN "operationId" TO "OperationId";
ALTER TABLE "MemoryFederationPackets" RENAME COLUMN "packetDigest" TO "PacketDigest";
ALTER TABLE "MemoryFederationPackets" RENAME COLUMN "body" TO "Body";
ALTER TABLE "memoryFederationSources" RENAME TO "Migration32_memoryFederationSources";
ALTER TABLE "Migration32_memoryFederationSources" RENAME TO "MemoryFederationSources";
ALTER TABLE "MemoryFederationSources" RENAME COLUMN "grantId" TO "GrantId";
ALTER TABLE "MemoryFederationSources" RENAME COLUMN "originId" TO "OriginId";
ALTER TABLE "MemoryFederationSources" RENAME COLUMN "origin" TO "Origin";
ALTER TABLE "MemoryFederationSources" RENAME COLUMN "recordDigest" TO "RecordDigest";
ALTER TABLE "MemoryFederationSources" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "MemoryFederationSources" RENAME COLUMN "spaceId" TO "SpaceId";
ALTER TABLE "MemoryFederationSources" RENAME COLUMN "sourceId" TO "SourceId";
ALTER TABLE "MemoryFederationSources" RENAME COLUMN "withdrawn" TO "Withdrawn";
ALTER TABLE "gatewayConfigOperations" RENAME TO "Migration32_gatewayConfigOperations";
ALTER TABLE "Migration32_gatewayConfigOperations" RENAME TO "GatewayConfigOperations";
ALTER TABLE "GatewayConfigOperations" RENAME COLUMN "operationId" TO "OperationId";
ALTER TABLE "GatewayConfigOperations" RENAME COLUMN "request" TO "Request";
ALTER TABLE "GatewayConfigOperations" RENAME COLUMN "response" TO "Response";
ALTER TABLE "gatewayRouteNames" RENAME TO "Migration32_gatewayRouteNames";
ALTER TABLE "Migration32_gatewayRouteNames" RENAME TO "GatewayRouteNames";
ALTER TABLE "GatewayRouteNames" RENAME COLUMN "name" TO "Name";
ALTER TABLE "GatewayRouteNames" RENAME COLUMN "routeId" TO "RouteId";
ALTER TABLE "gatewayConsumers" RENAME TO "Migration32_gatewayConsumers";
ALTER TABLE "Migration32_gatewayConsumers" RENAME TO "GatewayConsumers";
ALTER TABLE "GatewayConsumers" RENAME COLUMN "consumer" TO "Consumer";
ALTER TABLE "GatewayConsumers" RENAME COLUMN "configId" TO "ConfigId";
ALTER TABLE "gatewayInstances" RENAME TO "Migration32_gatewayInstances";
ALTER TABLE "Migration32_gatewayInstances" RENAME TO "GatewayInstances";
ALTER TABLE "GatewayInstances" RENAME COLUMN "instanceId" TO "InstanceId";
ALTER TABLE "GatewayInstances" RENAME COLUMN "instanceRevision" TO "InstanceRevision";
ALTER TABLE "GatewayInstances" RENAME COLUMN "configId" TO "ConfigId";
ALTER TABLE "gatewayRouteCounters" RENAME TO "Migration32_gatewayRouteCounters";
ALTER TABLE "Migration32_gatewayRouteCounters" RENAME TO "GatewayRouteCounters";
ALTER TABLE "GatewayRouteCounters" RENAME COLUMN "routeKey" TO "RouteKey";
ALTER TABLE "GatewayRouteCounters" RENAME COLUMN "nextOrdinal" TO "NextOrdinal";
ALTER TABLE "gatewayCalls" RENAME TO "Migration32_gatewayCalls";
ALTER TABLE "Migration32_gatewayCalls" RENAME TO "GatewayCalls";
ALTER TABLE "GatewayCalls" RENAME COLUMN "id" TO "Id";
ALTER TABLE "GatewayCalls" RENAME COLUMN "request" TO "Request";
ALTER TABLE "GatewayCalls" RENAME COLUMN "body" TO "Body";
ALTER TABLE "GatewayCalls" RENAME COLUMN "consumer" TO "Consumer";
ALTER TABLE "GatewayCalls" RENAME COLUMN "createdMs" TO "CreatedMs";
ALTER TABLE "GatewayCalls" RENAME COLUMN "ownerRun" TO "OwnerRun";
ALTER TABLE "GatewayCalls" RENAME COLUMN "accountingPrincipal" TO "AccountingPrincipal";
ALTER TABLE "gatewayAttempts" RENAME TO "Migration32_gatewayAttempts";
ALTER TABLE "Migration32_gatewayAttempts" RENAME TO "GatewayAttempts";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "id" TO "Id";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "callId" TO "CallId";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "number" TO "Number";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "state" TO "State";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "instanceId" TO "InstanceId";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "consumer" TO "Consumer";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "createdMs" TO "CreatedMs";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "admission" TO "Admission";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "body" TO "Body";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "budgetAccount" TO "BudgetAccount";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "budgetSample" TO "BudgetSample";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "workflowJob" TO "WorkflowJob";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "workflowStep" TO "WorkflowStep";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "workflowSample" TO "WorkflowSample";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "modelConfirmed" TO "ModelConfirmed";
ALTER TABLE "GatewayAttempts" RENAME COLUMN "accountingError" TO "AccountingError";
ALTER TABLE "gatewayResponses" RENAME TO "Migration32_gatewayResponses";
ALTER TABLE "Migration32_gatewayResponses" RENAME TO "GatewayResponses";
ALTER TABLE "GatewayResponses" RENAME COLUMN "attemptId" TO "AttemptId";
ALTER TABLE "GatewayResponses" RENAME COLUMN "body" TO "Body";
ALTER TABLE "gatewayScopes" RENAME TO "Migration32_gatewayScopes";
ALTER TABLE "Migration32_gatewayScopes" RENAME TO "GatewayScopes";
ALTER TABLE "GatewayScopes" RENAME COLUMN "attemptId" TO "AttemptId";
ALTER TABLE "GatewayScopes" RENAME COLUMN "groupId" TO "GroupId";
ALTER TABLE "gatewayReservations" RENAME TO "Migration32_gatewayReservations";
ALTER TABLE "Migration32_gatewayReservations" RENAME TO "GatewayReservations";
ALTER TABLE "GatewayReservations" RENAME COLUMN "attemptId" TO "AttemptId";
ALTER TABLE "GatewayReservations" RENAME COLUMN "groupId" TO "GroupId";
ALTER TABLE "GatewayReservations" RENAME COLUMN "metric" TO "Metric";
ALTER TABLE "GatewayReservations" RENAME COLUMN "unit" TO "Unit";
ALTER TABLE "GatewayReservations" RENAME COLUMN "currency" TO "Currency";
ALTER TABLE "GatewayReservations" RENAME COLUMN "body" TO "Body";
ALTER TABLE "GatewayReservations" RENAME COLUMN "reserved" TO "Reserved";
ALTER TABLE "GatewayReservations" RENAME COLUMN "actual" TO "Actual";
ALTER TABLE "GatewayReservations" RENAME COLUMN "status" TO "Status";
ALTER TABLE "gatewaySettlements" RENAME TO "Migration32_gatewaySettlements";
ALTER TABLE "Migration32_gatewaySettlements" RENAME TO "GatewaySettlements";
ALTER TABLE "GatewaySettlements" RENAME COLUMN "operationId" TO "OperationId";
ALTER TABLE "GatewaySettlements" RENAME COLUMN "attemptId" TO "AttemptId";
ALTER TABLE "GatewaySettlements" RENAME COLUMN "request" TO "Request";
ALTER TABLE "GatewaySettlements" RENAME COLUMN "response" TO "Response";
ALTER TABLE "gatewayUsageFacts" RENAME TO "Migration32_gatewayUsageFacts";
ALTER TABLE "Migration32_gatewayUsageFacts" RENAME TO "GatewayUsageFacts";
ALTER TABLE "GatewayUsageFacts" RENAME COLUMN "attemptId" TO "AttemptId";
ALTER TABLE "GatewayUsageFacts" RENAME COLUMN "metric" TO "Metric";
ALTER TABLE "GatewayUsageFacts" RENAME COLUMN "unit" TO "Unit";
ALTER TABLE "GatewayUsageFacts" RENAME COLUMN "currency" TO "Currency";
ALTER TABLE "GatewayUsageFacts" RENAME COLUMN "quantity" TO "Quantity";
ALTER TABLE "GatewayUsageFacts" RENAME COLUMN "provenance" TO "Provenance";
ALTER TABLE "GatewayUsageFacts" RENAME COLUMN "includedIn" TO "IncludedIn";
ALTER TABLE "gatewayHealth" RENAME TO "Migration32_gatewayHealth";
ALTER TABLE "Migration32_gatewayHealth" RENAME TO "GatewayHealth";
ALTER TABLE "GatewayHealth" RENAME COLUMN "instanceId" TO "InstanceId";
ALTER TABLE "GatewayHealth" RENAME COLUMN "body" TO "Body";
ALTER TABLE "gatewayCooldowns" RENAME TO "Migration32_gatewayCooldowns";
ALTER TABLE "Migration32_gatewayCooldowns" RENAME TO "GatewayCooldowns";
ALTER TABLE "GatewayCooldowns" RENAME COLUMN "scope" TO "Scope";
ALTER TABLE "GatewayCooldowns" RENAME COLUMN "untilMs" TO "UntilMs";
ALTER TABLE "gatewayFailures" RENAME TO "Migration32_gatewayFailures";
ALTER TABLE "Migration32_gatewayFailures" RENAME TO "GatewayFailures";
ALTER TABLE "GatewayFailures" RENAME COLUMN "attemptId" TO "AttemptId";
ALTER TABLE "GatewayFailures" RENAME COLUMN "body" TO "Body";
ALTER TABLE "gatewayHealthOutcomes" RENAME TO "Migration32_gatewayHealthOutcomes";
ALTER TABLE "Migration32_gatewayHealthOutcomes" RENAME TO "GatewayHealthOutcomes";
ALTER TABLE "GatewayHealthOutcomes" RENAME COLUMN "attemptId" TO "AttemptId";
ALTER TABLE "gatewayUsageObservations" RENAME TO "Migration32_gatewayUsageObservations";
ALTER TABLE "Migration32_gatewayUsageObservations" RENAME TO "GatewayUsageObservations";
ALTER TABLE "GatewayUsageObservations" RENAME COLUMN "attemptId" TO "AttemptId";
ALTER TABLE "GatewayUsageObservations" RENAME COLUMN "body" TO "Body";
ALTER TABLE "gatewayModelSelections" RENAME TO "Migration32_gatewayModelSelections";
ALTER TABLE "Migration32_gatewayModelSelections" RENAME TO "GatewayModelSelections";
ALTER TABLE "GatewayModelSelections" RENAME COLUMN "id" TO "Id";
ALTER TABLE "GatewayModelSelections" RENAME COLUMN "request" TO "Request";
ALTER TABLE "GatewayModelSelections" RENAME COLUMN "body" TO "Body";
ALTER TABLE "researchAccounts" RENAME TO "Migration32_researchAccounts";
ALTER TABLE "Migration32_researchAccounts" RENAME TO "ResearchAccounts";
ALTER TABLE "ResearchAccounts" RENAME COLUMN "accountId" TO "AccountId";
ALTER TABLE "ResearchAccounts" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "ResearchAccounts" RENAME COLUMN "requestLimit" TO "RequestLimit";
ALTER TABLE "ResearchAccounts" RENAME COLUMN "byteLimit" TO "ByteLimit";
ALTER TABLE "ResearchAccounts" RENAME COLUMN "requests" TO "Requests";
ALTER TABLE "ResearchAccounts" RENAME COLUMN "usedBytes" TO "UsedBytes";
ALTER TABLE "ResearchAccounts" RENAME COLUMN "reservedBytes" TO "ReservedBytes";
ALTER TABLE "researchRequests" RENAME TO "Migration32_researchRequests";
ALTER TABLE "Migration32_researchRequests" RENAME TO "ResearchRequests";
ALTER TABLE "ResearchRequests" RENAME COLUMN "id" TO "Id";
ALTER TABLE "ResearchRequests" RENAME COLUMN "accountId" TO "AccountId";
ALTER TABLE "ResearchRequests" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "ResearchRequests" RENAME COLUMN "owner" TO "Owner";
ALTER TABLE "ResearchRequests" RENAME COLUMN "callId" TO "CallId";
ALTER TABLE "ResearchRequests" RENAME COLUMN "request" TO "Request";
ALTER TABLE "ResearchRequests" RENAME COLUMN "reservation" TO "Reservation";
ALTER TABLE "ResearchRequests" RENAME COLUMN "fence" TO "Fence";
ALTER TABLE "ResearchRequests" RENAME COLUMN "state" TO "State";
ALTER TABLE "ResearchRequests" RENAME COLUMN "reservedBytes" TO "ReservedBytes";
ALTER TABLE "ResearchRequests" RENAME COLUMN "usedBytes" TO "UsedBytes";
ALTER TABLE "ResearchRequests" RENAME COLUMN "result" TO "Result";
ALTER TABLE "modelCandidateSelections" RENAME TO "Migration32_modelCandidateSelections";
ALTER TABLE "Migration32_modelCandidateSelections" RENAME TO "ModelCandidateSelections";
ALTER TABLE "ModelCandidateSelections" RENAME COLUMN "attemptId" TO "AttemptId";
ALTER TABLE "ModelCandidateSelections" RENAME COLUMN "body" TO "Body";
ALTER TABLE "modelCandidateRunAnchors" RENAME TO "Migration32_modelCandidateRunAnchors";
ALTER TABLE "Migration32_modelCandidateRunAnchors" RENAME TO "ModelCandidateRunAnchors";
ALTER TABLE "ModelCandidateRunAnchors" RENAME COLUMN "attemptId" TO "AttemptId";
ALTER TABLE "ModelCandidateRunAnchors" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "ModelCandidateRunAnchors" RENAME COLUMN "sourceDigest" TO "SourceDigest";
ALTER TABLE "runCandidateRecoveries" RENAME TO "Migration32_runCandidateRecoveries";
ALTER TABLE "Migration32_runCandidateRecoveries" RENAME TO "RunCandidateRecoveries";
ALTER TABLE "RunCandidateRecoveries" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "RunCandidateRecoveries" RENAME COLUMN "operationId" TO "OperationId";
ALTER TABLE "RunCandidateRecoveries" RENAME COLUMN "requestHash" TO "RequestHash";
ALTER TABLE "RunCandidateRecoveries" RENAME COLUMN "body" TO "Body";
ALTER TABLE "modelSelectorSamples" RENAME TO "Migration32_modelSelectorSamples";
ALTER TABLE "Migration32_modelSelectorSamples" RENAME TO "ModelSelectorSamples";
ALTER TABLE "ModelSelectorSamples" RENAME COLUMN "id" TO "Id";
ALTER TABLE "ModelSelectorSamples" RENAME COLUMN "owner" TO "Owner";
ALTER TABLE "ModelSelectorSamples" RENAME COLUMN "parentId" TO "ParentId";
ALTER TABLE "ModelSelectorSamples" RENAME COLUMN "accountId" TO "AccountId";
ALTER TABLE "ModelSelectorSamples" RENAME COLUMN "workflowJob" TO "WorkflowJob";
ALTER TABLE "ModelSelectorSamples" RENAME COLUMN "workflowStep" TO "WorkflowStep";
ALTER TABLE "ModelSelectorSamples" RENAME COLUMN "reservedTokens" TO "ReservedTokens";
ALTER TABLE "ModelSelectorSamples" RENAME COLUMN "outputTokens" TO "OutputTokens";
ALTER TABLE "ModelSelectorSamples" RENAME COLUMN "released" TO "Released";
ALTER TABLE "ModelSelectorSamples" RENAME COLUMN "body" TO "Body";
ALTER TABLE "ModelSelectorSamples" RENAME COLUMN "candidateAttempt" TO "CandidateAttempt";
ALTER TABLE "ModelSelectorSamples" RENAME COLUMN "candidateDigest" TO "CandidateDigest";
ALTER TABLE "ModelSelectorSamples" RENAME COLUMN "selectorAttempt" TO "SelectorAttempt";
ALTER TABLE "ModelSelectorSamples" RENAME COLUMN "selectionError" TO "SelectionError";
ALTER TABLE "gatewayRemoteOperations" RENAME TO "Migration32_gatewayRemoteOperations";
ALTER TABLE "Migration32_gatewayRemoteOperations" RENAME TO "GatewayRemoteOperations";
ALTER TABLE "GatewayRemoteOperations" RENAME COLUMN "attemptId" TO "AttemptId";
ALTER TABLE "GatewayRemoteOperations" RENAME COLUMN "body" TO "Body";
ALTER TABLE "gatewayOperationContexts" RENAME TO "Migration32_gatewayOperationContexts";
ALTER TABLE "Migration32_gatewayOperationContexts" RENAME TO "GatewayOperationContexts";
ALTER TABLE "GatewayOperationContexts" RENAME COLUMN "attemptId" TO "AttemptId";
ALTER TABLE "GatewayOperationContexts" RENAME COLUMN "sourceDigest" TO "SourceDigest";
ALTER TABLE "GatewayOperationContexts" RENAME COLUMN "deadlineMs" TO "DeadlineMs";
ALTER TABLE "gatewayOperationRequests" RENAME TO "Migration32_gatewayOperationRequests";
ALTER TABLE "Migration32_gatewayOperationRequests" RENAME TO "GatewayOperationRequests";
ALTER TABLE "GatewayOperationRequests" RENAME COLUMN "attemptId" TO "AttemptId";
ALTER TABLE "GatewayOperationRequests" RENAME COLUMN "body" TO "Body";
ALTER TABLE "gatewayOperationCleanup" RENAME TO "Migration32_gatewayOperationCleanup";
ALTER TABLE "Migration32_gatewayOperationCleanup" RENAME TO "GatewayOperationCleanup";
ALTER TABLE "GatewayOperationCleanup" RENAME COLUMN "attemptId" TO "AttemptId";
ALTER TABLE "GatewayOperationCleanup" RENAME COLUMN "nextMs" TO "NextMs";
ALTER TABLE "GatewayOperationCleanup" RENAME COLUMN "failures" TO "Failures";
ALTER TABLE "GatewayOperationCleanup" RENAME COLUMN "lastCode" TO "LastCode";
ALTER TABLE "gatewayOperationFrames" RENAME TO "Migration32_gatewayOperationFrames";
ALTER TABLE "Migration32_gatewayOperationFrames" RENAME TO "GatewayOperationFrames";
ALTER TABLE "GatewayOperationFrames" RENAME COLUMN "attemptId" TO "AttemptId";
ALTER TABLE "GatewayOperationFrames" RENAME COLUMN "ordinal" TO "Ordinal";
ALTER TABLE "GatewayOperationFrames" RENAME COLUMN "cursor" TO "Cursor";
ALTER TABLE "GatewayOperationFrames" RENAME COLUMN "body" TO "Body";
ALTER TABLE "GatewayOperationFrames" RENAME COLUMN "bytes" TO "Bytes";
ALTER TABLE "gatewayOperationInitial" RENAME TO "Migration32_gatewayOperationInitial";
ALTER TABLE "Migration32_gatewayOperationInitial" RENAME TO "GatewayOperationInitial";
ALTER TABLE "GatewayOperationInitial" RENAME COLUMN "attemptId" TO "AttemptId";
ALTER TABLE "GatewayOperationInitial" RENAME COLUMN "body" TO "Body";
ALTER TABLE "summaryPrograms" RENAME TO "Migration32_summaryPrograms";
ALTER TABLE "Migration32_summaryPrograms" RENAME TO "SummaryPrograms";
ALTER TABLE "SummaryPrograms" RENAME COLUMN "id" TO "Id";
ALTER TABLE "SummaryPrograms" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "SummaryPrograms" RENAME COLUMN "state" TO "State";
ALTER TABLE "SummaryPrograms" RENAME COLUMN "body" TO "Body";
ALTER TABLE "workflowBudgets" RENAME TO "Migration32_workflowBudgets";
ALTER TABLE "Migration32_workflowBudgets" RENAME TO "WorkflowBudgets";
ALTER TABLE "WorkflowBudgets" RENAME COLUMN "jobId" TO "JobId";
ALTER TABLE "WorkflowBudgets" RENAME COLUMN "maxTurns" TO "MaxTurns";
ALTER TABLE "WorkflowBudgets" RENAME COLUMN "maxOutputTokens" TO "MaxOutputTokens";
ALTER TABLE "workflowIterations" RENAME TO "Migration32_workflowIterations";
ALTER TABLE "Migration32_workflowIterations" RENAME TO "WorkflowIterations";
ALTER TABLE "WorkflowIterations" RENAME COLUMN "jobId" TO "JobId";
ALTER TABLE "WorkflowIterations" RENAME COLUMN "loopPath" TO "LoopPath";
ALTER TABLE "WorkflowIterations" RENAME COLUMN "iteration" TO "Iteration";
ALTER TABLE "WorkflowIterations" RENAME COLUMN "state" TO "State";
ALTER TABLE "WorkflowIterations" RENAME COLUMN "input" TO "Input";
ALTER TABLE "WorkflowIterations" RENAME COLUMN "inputDigest" TO "InputDigest";
ALTER TABLE "WorkflowIterations" RENAME COLUMN "output" TO "Output";
ALTER TABLE "WorkflowIterations" RENAME COLUMN "stateDigest" TO "StateDigest";
ALTER TABLE "WorkflowIterations" RENAME COLUMN "updatedAt" TO "UpdatedAt";
ALTER TABLE "gatewayConfigVersions" RENAME TO "Migration32_gatewayConfigVersions";
ALTER TABLE "Migration32_gatewayConfigVersions" RENAME TO "GatewayConfigVersions";
ALTER TABLE "GatewayConfigVersions" RENAME COLUMN "kind" TO "Kind";
ALTER TABLE "GatewayConfigVersions" RENAME COLUMN "id" TO "Id";
ALTER TABLE "GatewayConfigVersions" RENAME COLUMN "revision" TO "Revision";
ALTER TABLE "GatewayConfigVersions" RENAME COLUMN "body" TO "Body";
ALTER TABLE "gatewayConfigHeads" RENAME TO "Migration32_gatewayConfigHeads";
ALTER TABLE "Migration32_gatewayConfigHeads" RENAME TO "GatewayConfigHeads";
ALTER TABLE "GatewayConfigHeads" RENAME COLUMN "kind" TO "Kind";
ALTER TABLE "GatewayConfigHeads" RENAME COLUMN "id" TO "Id";
ALTER TABLE "GatewayConfigHeads" RENAME COLUMN "revision" TO "Revision";
ALTER TABLE "modelCalls" RENAME TO "Migration32_modelCalls";
ALTER TABLE "Migration32_modelCalls" RENAME TO "ModelCalls";
ALTER TABLE "ModelCalls" RENAME COLUMN "id" TO "Id";
ALTER TABLE "ModelCalls" RENAME COLUMN "principalId" TO "PrincipalId";
ALTER TABLE "ModelCalls" RENAME COLUMN "idemKey" TO "IdemKey";
ALTER TABLE "ModelCalls" RENAME COLUMN "requestHash" TO "RequestHash";
ALTER TABLE "ModelCalls" RENAME COLUMN "model" TO "Model";
ALTER TABLE "ModelCalls" RENAME COLUMN "request" TO "Request";
ALTER TABLE "ModelCalls" RENAME COLUMN "status" TO "Status";
ALTER TABLE "ModelCalls" RENAME COLUMN "target" TO "Target";
ALTER TABLE "ModelCalls" RENAME COLUMN "afterCallId" TO "AfterCallId";
ALTER TABLE "ModelCalls" RENAME COLUMN "output" TO "Output";
ALTER TABLE "ModelCalls" RENAME COLUMN "reply" TO "Reply";
ALTER TABLE "ModelCalls" RENAME COLUMN "stopReason" TO "StopReason";
ALTER TABLE "ModelCalls" RENAME COLUMN "usage" TO "Usage";
ALTER TABLE "ModelCalls" RENAME COLUMN "cost" TO "Cost";
ALTER TABLE "ModelCalls" RENAME COLUMN "error" TO "Error";
ALTER TABLE "ModelCalls" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "ModelCalls" RENAME COLUMN "updatedAt" TO "UpdatedAt";
ALTER TABLE "ModelCalls" RENAME COLUMN "authority" TO "Authority";
ALTER TABLE "ModelCalls" RENAME COLUMN "admittedAccess" TO "AdmittedAccess";
ALTER TABLE "modelCallEvents" RENAME TO "Migration32_modelCallEvents";
ALTER TABLE "Migration32_modelCallEvents" RENAME TO "ModelCallEvents";
ALTER TABLE "ModelCallEvents" RENAME COLUMN "callId" TO "CallId";
ALTER TABLE "ModelCallEvents" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "ModelCallEvents" RENAME COLUMN "kind" TO "Kind";
ALTER TABLE "ModelCallEvents" RENAME COLUMN "payload" TO "Payload";
ALTER TABLE "ModelCallEvents" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "artifacts" RENAME TO "Migration32_artifacts";
ALTER TABLE "Migration32_artifacts" RENAME TO "Artifacts";
ALTER TABLE "Artifacts" RENAME COLUMN "id" TO "Id";
ALTER TABLE "Artifacts" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "Artifacts" RENAME COLUMN "callId" TO "CallId";
ALTER TABLE "Artifacts" RENAME COLUMN "sha256" TO "Sha256";
ALTER TABLE "Artifacts" RENAME COLUMN "size" TO "Size";
ALTER TABLE "Artifacts" RENAME COLUMN "body" TO "Body";
ALTER TABLE "principals" RENAME TO "Migration32_principals";
ALTER TABLE "Migration32_principals" RENAME TO "Principals";
ALTER TABLE "Principals" RENAME COLUMN "id" TO "Id";
ALTER TABLE "Principals" RENAME COLUMN "name" TO "Name";
ALTER TABLE "Principals" RENAME COLUMN "status" TO "Status";
ALTER TABLE "Principals" RENAME COLUMN "access" TO "Access";
ALTER TABLE "Principals" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "Principals" RENAME COLUMN "createdBy" TO "CreatedBy";
ALTER TABLE "Principals" RENAME COLUMN "disabledAt" TO "DisabledAt";
ALTER TABLE "principalKeys" RENAME TO "Migration32_principalKeys";
ALTER TABLE "Migration32_principalKeys" RENAME TO "PrincipalKeys";
ALTER TABLE "PrincipalKeys" RENAME COLUMN "keyId" TO "KeyId";
ALTER TABLE "PrincipalKeys" RENAME COLUMN "principalId" TO "PrincipalId";
ALTER TABLE "PrincipalKeys" RENAME COLUMN "name" TO "Name";
ALTER TABLE "PrincipalKeys" RENAME COLUMN "verifier" TO "Verifier";
ALTER TABLE "PrincipalKeys" RENAME COLUMN "access" TO "Access";
ALTER TABLE "PrincipalKeys" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "PrincipalKeys" RENAME COLUMN "createdBy" TO "CreatedBy";
ALTER TABLE "PrincipalKeys" RENAME COLUMN "expiresAt" TO "ExpiresAt";
ALTER TABLE "PrincipalKeys" RENAME COLUMN "revokedAt" TO "RevokedAt";
ALTER TABLE "PrincipalKeys" RENAME COLUMN "lastUsedAt" TO "LastUsedAt";
ALTER TABLE "attentionCounter" RENAME TO "Migration32_attentionCounter";
ALTER TABLE "Migration32_attentionCounter" RENAME TO "AttentionCounter";
ALTER TABLE "AttentionCounter" RENAME COLUMN "id" TO "Id";
ALTER TABLE "AttentionCounter" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "attentionItems" RENAME TO "Migration32_attentionItems";
ALTER TABLE "Migration32_attentionItems" RENAME TO "AttentionItems";
ALTER TABLE "AttentionItems" RENAME COLUMN "id" TO "Id";
ALTER TABLE "AttentionItems" RENAME COLUMN "sourceKind" TO "SourceKind";
ALTER TABLE "AttentionItems" RENAME COLUMN "sourceId" TO "SourceId";
ALTER TABLE "AttentionItems" RENAME COLUMN "kind" TO "Kind";
ALTER TABLE "AttentionItems" RENAME COLUMN "reason" TO "Reason";
ALTER TABLE "AttentionItems" RENAME COLUMN "subject" TO "Subject";
ALTER TABLE "AttentionItems" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "AttentionItems" RENAME COLUMN "workspaceId" TO "WorkspaceId";
ALTER TABLE "AttentionItems" RENAME COLUMN "recipeId" TO "RecipeId";
ALTER TABLE "AttentionItems" RENAME COLUMN "recipeRevision" TO "RecipeRevision";
ALTER TABLE "AttentionItems" RENAME COLUMN "triggerId" TO "TriggerId";
ALTER TABLE "AttentionItems" RENAME COLUMN "sessionSequence" TO "SessionSequence";
ALTER TABLE "AttentionItems" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "AttentionItems" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "attentionEvents" RENAME TO "Migration32_attentionEvents";
ALTER TABLE "Migration32_attentionEvents" RENAME TO "AttentionEvents";
ALTER TABLE "AttentionEvents" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "AttentionEvents" RENAME COLUMN "eventKind" TO "EventKind";
ALTER TABLE "AttentionEvents" RENAME COLUMN "itemId" TO "ItemId";
ALTER TABLE "AttentionEvents" RENAME COLUMN "principalId" TO "PrincipalId";
ALTER TABLE "AttentionEvents" RENAME COLUMN "itemKind" TO "ItemKind";
ALTER TABLE "AttentionEvents" RENAME COLUMN "reason" TO "Reason";
ALTER TABLE "AttentionEvents" RENAME COLUMN "subject" TO "Subject";
ALTER TABLE "AttentionEvents" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "AttentionEvents" RENAME COLUMN "workspaceId" TO "WorkspaceId";
ALTER TABLE "AttentionEvents" RENAME COLUMN "recipeId" TO "RecipeId";
ALTER TABLE "AttentionEvents" RENAME COLUMN "recipeRevision" TO "RecipeRevision";
ALTER TABLE "AttentionEvents" RENAME COLUMN "triggerId" TO "TriggerId";
ALTER TABLE "AttentionEvents" RENAME COLUMN "sessionSequence" TO "SessionSequence";
ALTER TABLE "AttentionEvents" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "attentionSeen" RENAME TO "Migration32_attentionSeen";
ALTER TABLE "Migration32_attentionSeen" RENAME TO "AttentionSeen";
ALTER TABLE "AttentionSeen" RENAME COLUMN "principalId" TO "PrincipalId";
ALTER TABLE "AttentionSeen" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "AttentionSeen" RENAME COLUMN "cursor" TO "Cursor";
ALTER TABLE "attentionDirty" RENAME TO "Migration32_attentionDirty";
ALTER TABLE "Migration32_attentionDirty" RENAME TO "AttentionDirty";
ALTER TABLE "AttentionDirty" RENAME COLUMN "sourceKind" TO "SourceKind";
ALTER TABLE "AttentionDirty" RENAME COLUMN "sourceId" TO "SourceId";
ALTER TABLE "jobBindings" RENAME TO "Migration32_jobBindings";
ALTER TABLE "Migration32_jobBindings" RENAME TO "JobBindings";
ALTER TABLE "JobBindings" RENAME COLUMN "jobId" TO "JobId";
ALTER TABLE "JobBindings" RENAME COLUMN "binding" TO "Binding";
ALTER TABLE "jobInteractions" RENAME TO "Migration32_jobInteractions";
ALTER TABLE "Migration32_jobInteractions" RENAME TO "JobInteractions";
ALTER TABLE "JobInteractions" RENAME COLUMN "jobId" TO "JobId";
ALTER TABLE "JobInteractions" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "JobInteractions" RENAME COLUMN "actor" TO "Actor";
ALTER TABLE "JobInteractions" RENAME COLUMN "preview" TO "Preview";
ALTER TABLE "JobInteractions" RENAME COLUMN "receipt" TO "Receipt";
ALTER TABLE "JobInteractions" RENAME COLUMN "directActor" TO "DirectActor";
ALTER TABLE "worktrees" RENAME TO "Migration32_worktrees";
ALTER TABLE "Migration32_worktrees" RENAME TO "Worktrees";
ALTER TABLE "Worktrees" RENAME COLUMN "id" TO "Id";
ALTER TABLE "Worktrees" RENAME COLUMN "workspaceId" TO "WorkspaceId";
ALTER TABLE "Worktrees" RENAME COLUMN "name" TO "Name";
ALTER TABLE "Worktrees" RENAME COLUMN "path" TO "Path";
ALTER TABLE "Worktrees" RENAME COLUMN "branch" TO "Branch";
ALTER TABLE "Worktrees" RENAME COLUMN "baseCommit" TO "BaseCommit";
ALTER TABLE "Worktrees" RENAME COLUMN "gitDir" TO "GitDir";
ALTER TABLE "Worktrees" RENAME COLUMN "gitDevice" TO "GitDevice";
ALTER TABLE "Worktrees" RENAME COLUMN "gitInode" TO "GitInode";
ALTER TABLE "Worktrees" RENAME COLUMN "adminDir" TO "AdminDir";
ALTER TABLE "Worktrees" RENAME COLUMN "device" TO "Device";
ALTER TABLE "Worktrees" RENAME COLUMN "inode" TO "Inode";
ALTER TABLE "Worktrees" RENAME COLUMN "state" TO "State";
ALTER TABLE "Worktrees" RENAME COLUMN "error" TO "Error";
ALTER TABLE "Worktrees" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "Worktrees" RENAME COLUMN "updatedAt" TO "UpdatedAt";
ALTER TABLE "remoteExecutions" RENAME TO "Migration32_remoteExecutions";
ALTER TABLE "Migration32_remoteExecutions" RENAME TO "RemoteExecutions";
ALTER TABLE "RemoteExecutions" RENAME COLUMN "id" TO "Id";
ALTER TABLE "RemoteExecutions" RENAME COLUMN "principalId" TO "PrincipalId";
ALTER TABLE "RemoteExecutions" RENAME COLUMN "requestDigest" TO "RequestDigest";
ALTER TABLE "RemoteExecutions" RENAME COLUMN "body" TO "Body";
ALTER TABLE "recipeMembers" RENAME TO "Migration32_recipeMembers";
ALTER TABLE "Migration32_recipeMembers" RENAME TO "RecipeMembers";
ALTER TABLE "RecipeMembers" RENAME COLUMN "id" TO "Id";
ALTER TABLE "RecipeMembers" RENAME COLUMN "family" TO "Family";
ALTER TABLE "RecipeMembers" RENAME COLUMN "active" TO "Active";
ALTER TABLE "recipeLegacyBranches" RENAME TO "Migration32_recipeLegacyBranches";
ALTER TABLE "Migration32_recipeLegacyBranches" RENAME TO "RecipeLegacyBranches";
ALTER TABLE "RecipeLegacyBranches" RENAME COLUMN "family" TO "Family";
ALTER TABLE "RecipeLegacyBranches" RENAME COLUMN "revision" TO "Revision";
ALTER TABLE "RecipeLegacyBranches" RENAME COLUMN "member" TO "Member";
ALTER TABLE "configDeletions" RENAME TO "Migration32_configDeletions";
ALTER TABLE "Migration32_configDeletions" RENAME TO "ConfigDeletions";
ALTER TABLE "ConfigDeletions" RENAME COLUMN "kind" TO "Kind";
ALTER TABLE "ConfigDeletions" RENAME COLUMN "id" TO "Id";
ALTER TABLE "ConfigDeletions" RENAME COLUMN "revision" TO "Revision";
ALTER TABLE "ConfigDeletions" RENAME COLUMN "deletedAtUnixMs" TO "DeletedAtUnixMs";
ALTER TABLE "ConfigDeletions" RENAME COLUMN "actor" TO "Actor";
ALTER TABLE "agentCompactions" RENAME TO "Migration32_agentCompactions";
ALTER TABLE "Migration32_agentCompactions" RENAME TO "AgentCompactions";
ALTER TABLE "AgentCompactions" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "AgentCompactions" RENAME COLUMN "agentId" TO "AgentId";
ALTER TABLE "AgentCompactions" RENAME COLUMN "executionId" TO "ExecutionId";
ALTER TABLE "AgentCompactions" RENAME COLUMN "id" TO "Id";
ALTER TABLE "AgentCompactions" RENAME COLUMN "throughOrdinal" TO "ThroughOrdinal";
ALTER TABLE "AgentCompactions" RENAME COLUMN "body" TO "Body";
ALTER TABLE "AgentCompactions" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "agentCompactionAttempts" RENAME TO "Migration32_agentCompactionAttempts";
ALTER TABLE "Migration32_agentCompactionAttempts" RENAME TO "AgentCompactionAttempts";
ALTER TABLE "AgentCompactionAttempts" RENAME COLUMN "sequence" TO "Sequence";
ALTER TABLE "AgentCompactionAttempts" RENAME COLUMN "agentId" TO "AgentId";
ALTER TABLE "AgentCompactionAttempts" RENAME COLUMN "executionId" TO "ExecutionId";
ALTER TABLE "AgentCompactionAttempts" RENAME COLUMN "id" TO "Id";
ALTER TABLE "AgentCompactionAttempts" RENAME COLUMN "state" TO "State";
ALTER TABLE "AgentCompactionAttempts" RENAME COLUMN "errorCode" TO "ErrorCode";
ALTER TABLE "AgentCompactionAttempts" RENAME COLUMN "windowTokens" TO "WindowTokens";
ALTER TABLE "AgentCompactionAttempts" RENAME COLUMN "windowSource" TO "WindowSource";
ALTER TABLE "sessionSettings" RENAME TO "Migration32_sessionSettings";
ALTER TABLE "Migration32_sessionSettings" RENAME TO "SessionSettings";
ALTER TABLE "SessionSettings" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "SessionSettings" RENAME COLUMN "revision" TO "Revision";
ALTER TABLE "SessionSettings" RENAME COLUMN "body" TO "Body";
ALTER TABLE "sessionApprovalModes" RENAME TO "Migration32_sessionApprovalModes";
ALTER TABLE "Migration32_sessionApprovalModes" RENAME TO "SessionApprovalModes";
ALTER TABLE "SessionApprovalModes" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "SessionApprovalModes" RENAME COLUMN "mode" TO "Mode";
ALTER TABLE "SessionApprovalModes" RENAME COLUMN "setBy" TO "SetBy";
ALTER TABLE "SessionApprovalModes" RENAME COLUMN "setAt" TO "SetAt";
ALTER TABLE "permissionRules" RENAME TO "Migration32_permissionRules";
ALTER TABLE "Migration32_permissionRules" RENAME TO "PermissionRules";
ALTER TABLE "PermissionRules" RENAME COLUMN "id" TO "Id";
ALTER TABLE "PermissionRules" RENAME COLUMN "workspaceId" TO "WorkspaceId";
ALTER TABLE "PermissionRules" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "PermissionRules" RENAME COLUMN "rule" TO "Rule";
ALTER TABLE "PermissionRules" RENAME COLUMN "createdBy" TO "CreatedBy";
ALTER TABLE "PermissionRules" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "memoryIndexChunks" RENAME TO "Migration32_memoryIndexChunks";
ALTER TABLE "Migration32_memoryIndexChunks" RENAME TO "MemoryIndexChunks";
ALTER TABLE "MemoryIndexChunks" RENAME COLUMN "lineage" TO "Lineage";
ALTER TABLE "MemoryIndexChunks" RENAME COLUMN "id" TO "Id";
ALTER TABLE "MemoryIndexChunks" RENAME COLUMN "sourceId" TO "SourceId";
ALTER TABLE "MemoryIndexChunks" RENAME COLUMN "source" TO "Source";
ALTER TABLE "MemoryIndexChunks" RENAME COLUMN "body" TO "Body";
ALTER TABLE "MemoryIndexChunks" RENAME COLUMN "bytes" TO "Bytes";
ALTER TABLE "MemoryIndexChunks" RENAME COLUMN "rowDigest" TO "RowDigest";
ALTER TABLE "MemoryIndexChunks" RENAME COLUMN "written" TO "Written";
ALTER TABLE "agentTeams" RENAME TO "Migration32_agentTeams";
ALTER TABLE "Migration32_agentTeams" RENAME TO "AgentTeams";
ALTER TABLE "AgentTeams" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "AgentTeams" RENAME COLUMN "name" TO "Name";
ALTER TABLE "AgentTeams" RENAME COLUMN "description" TO "Description";
ALTER TABLE "AgentTeams" RENAME COLUMN "idemKey" TO "IdemKey";
ALTER TABLE "AgentTeams" RENAME COLUMN "ended" TO "Ended";
ALTER TABLE "AgentTeams" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "taskMemos" RENAME TO "Migration32_taskMemos";
ALTER TABLE "Migration32_taskMemos" RENAME TO "TaskMemos";
ALTER TABLE "TaskMemos" RENAME COLUMN "workspaceId" TO "WorkspaceId";
ALTER TABLE "TaskMemos" RENAME COLUMN "revision" TO "Revision";
ALTER TABLE "TaskMemos" RENAME COLUMN "body" TO "Body";
ALTER TABLE "executionApprovals" RENAME TO "Migration32_executionApprovals";
ALTER TABLE "Migration32_executionApprovals" RENAME TO "ExecutionApprovals";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "id" TO "Id";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "ownerKind" TO "OwnerKind";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "sessionId" TO "SessionId";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "agentId" TO "AgentId";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "executionId" TO "ExecutionId";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "epoch" TO "Epoch";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "jobId" TO "JobId";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "stepPath" TO "StepPath";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "attempt" TO "Attempt";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "callId" TO "CallId";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "body" TO "Body";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "state" TO "State";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "consumed" TO "Consumed";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "decider" TO "Decider";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "hook" TO "Hook";
ALTER TABLE "ExecutionApprovals" RENAME COLUMN "attentionKind" TO "AttentionKind";
ALTER TABLE "workflowWaits" RENAME TO "Migration32_workflowWaits";
ALTER TABLE "Migration32_workflowWaits" RENAME TO "WorkflowWaits";
ALTER TABLE "WorkflowWaits" RENAME COLUMN "jobId" TO "JobId";
ALTER TABLE "WorkflowWaits" RENAME COLUMN "stepPath" TO "StepPath";
ALTER TABLE "WorkflowWaits" RENAME COLUMN "kind" TO "Kind";
ALTER TABLE "WorkflowWaits" RENAME COLUMN "state" TO "State";
ALTER TABLE "WorkflowWaits" RENAME COLUMN "config" TO "Config";
ALTER TABLE "WorkflowWaits" RENAME COLUMN "input" TO "Input";
ALTER TABLE "WorkflowWaits" RENAME COLUMN "createdMs" TO "CreatedMs";
ALTER TABLE "WorkflowWaits" RENAME COLUMN "deadlineMs" TO "DeadlineMs";
ALTER TABLE "WorkflowWaits" RENAME COLUMN "wakeMs" TO "WakeMs";
ALTER TABLE "WorkflowWaits" RENAME COLUMN "signal" TO "Signal";
ALTER TABLE "WorkflowWaits" RENAME COLUMN "idempotencyKey" TO "IdempotencyKey";
ALTER TABLE "WorkflowWaits" RENAME COLUMN "payload" TO "Payload";
ALTER TABLE "runApprovalTurns" RENAME TO "Migration32_runApprovalTurns";
ALTER TABLE "Migration32_runApprovalTurns" RENAME TO "RunApprovalTurns";
ALTER TABLE "RunApprovalTurns" RENAME COLUMN "runId" TO "RunId";
ALTER TABLE "RunApprovalTurns" RENAME COLUMN "callId" TO "CallId";
ALTER TABLE "RunApprovalTurns" RENAME COLUMN "calls" TO "Calls";
ALTER TABLE "RunApprovalTurns" RENAME COLUMN "snapshot" TO "Snapshot";
ALTER TABLE "RunApprovalTurns" RENAME COLUMN "needsWorker" TO "NeedsWorker";
ALTER TABLE "agentApprovalTurns" RENAME TO "Migration32_agentApprovalTurns";
ALTER TABLE "Migration32_agentApprovalTurns" RENAME TO "AgentApprovalTurns";
ALTER TABLE "AgentApprovalTurns" RENAME COLUMN "executionId" TO "ExecutionId";
ALTER TABLE "AgentApprovalTurns" RENAME COLUMN "callId" TO "CallId";
ALTER TABLE "AgentApprovalTurns" RENAME COLUMN "calls" TO "Calls";
ALTER TABLE "AgentApprovalTurns" RENAME COLUMN "snapshot" TO "Snapshot";
ALTER TABLE "computers" RENAME TO "Migration32_computers";
ALTER TABLE "Migration32_computers" RENAME TO "Computers";
ALTER TABLE "Computers" RENAME COLUMN "id" TO "Id";
ALTER TABLE "Computers" RENAME COLUMN "principalId" TO "PrincipalId";
ALTER TABLE "Computers" RENAME COLUMN "name" TO "Name";
ALTER TABLE "Computers" RENAME COLUMN "platform" TO "Platform";
ALTER TABLE "Computers" RENAME COLUMN "seenAt" TO "SeenAt";
ALTER TABLE "folders" RENAME TO "Migration32_folders";
ALTER TABLE "Migration32_folders" RENAME TO "Folders";
ALTER TABLE "Folders" RENAME COLUMN "id" TO "Id";
ALTER TABLE "Folders" RENAME COLUMN "computerId" TO "ComputerId";
ALTER TABLE "Folders" RENAME COLUMN "path" TO "Path";
ALTER TABLE "Folders" RENAME COLUMN "context" TO "Context";
ALTER TABLE "Folders" RENAME COLUMN "createdAt" TO "CreatedAt";
ALTER TABLE "jobExecutionPermits" RENAME TO "Migration32_jobExecutionPermits";
ALTER TABLE "Migration32_jobExecutionPermits" RENAME TO "JobExecutionPermits";
ALTER TABLE "JobExecutionPermits" RENAME COLUMN "jobId" TO "JobId";
ALTER TABLE "JobExecutionPermits" RENAME COLUMN "resourceGroup" TO "ResourceGroup";
ALTER TABLE "JobExecutionPermits" RENAME COLUMN "capacity" TO "Capacity";
ALTER TABLE "gatewayAccountingOwners" RENAME TO "Migration32_gatewayAccountingOwners";
ALTER TABLE "Migration32_gatewayAccountingOwners" RENAME TO "GatewayAccountingOwners";
ALTER TABLE "GatewayAccountingOwners" RENAME COLUMN "callId" TO "CallId";
ALTER TABLE "GatewayAccountingOwners" RENAME COLUMN "accountId" TO "AccountId";
CREATE UNIQUE INDEX OneActiveRun ON Runs (SessionId) WHERE State IN ('queued','running','awaitingPermission','reconcileRequired');
CREATE INDEX EventSessionKind ON Events (SessionId, Kind, Sequence);
CREATE INDEX MessageSession ON Messages (SessionId, Ordinal);
CREATE INDEX MessageRun ON Messages (RunId, Ordinal);
CREATE INDEX SessionJobs ON Jobs (SessionId, Ordinal);
CREATE INDEX TriggerDue ON Triggers (State, NextDueMs);
CREATE INDEX TriggerPending ON TriggerFires (State, Ordinal);
CREATE INDEX PendingSessionInputs ON SessionInputs (SessionId, Ordinal) WHERE State='pending';
CREATE INDEX InputCronPending ON SessionInputs (SessionId, json_extract(Source,'$.taskId'), State);
CREATE INDEX SessionCronDue ON SessionCrons (State, NextMs);
CREATE INDEX ContextCompactionsSession ON ContextCompactions (SessionId, Ordinal);
CREATE INDEX AutomaticCompactionRun ON AutomaticCompactionAttempts (RunId, Ordinal);
CREATE INDEX AutomaticCompactionSession ON AutomaticCompactionAttempts (SessionId, Ordinal);
CREATE UNIQUE INDEX OneActiveAgentExecution ON AgentExecutions (AgentId) WHERE State IN ('queued','running','waitingApproval','paused','interrupted','reconcileRequired');
CREATE INDEX AgentExecutionOwner ON AgentExecutions (SessionId, AgentId, Ordinal);
CREATE INDEX AgentMessageOwner ON AgentMessages (AgentId, Ordinal);
CREATE INDEX AgentInboxOwner ON AgentInbox (AgentId, State, Sequence);
CREATE INDEX AgentActivityOwner ON AgentActivities (AgentId, ExecutionId, Sequence);
CREATE INDEX BudgetChildOwner ON BudgetHolds (ParentAccount, Settled);
CREATE INDEX BudgetSampleOwner ON BudgetSamples (Owner, Kind);
CREATE INDEX AgentNotificationRecipient ON AgentNotifications (SessionId, OriginKind, OriginId, Consumed);
CREATE INDEX MemorySourceChangesSpace ON MemorySourceChanges (Authority, SpaceId, Sequence);
CREATE INDEX MemoryGenerationsReady ON MemoryGenerations (State, LeaseUntil);
CREATE INDEX MemoryQueryQueue ON MemoryQueries (State, LeaseUntil);
CREATE INDEX MemoryQueryGeneration ON MemoryQueries (GenerationId, State);
CREATE INDEX MemoryCaptureReady ON MemoryCaptures (State, NextAttemptAt, LeaseUntil, Sequence);
CREATE INDEX MemoryCaptureSpace ON MemoryCaptures (Authority, SpaceId, Sequence);
CREATE INDEX MemoryCaptureOrigin ON MemoryCaptures (Authority, SpaceId, OriginSession, OriginKind, OriginRun, OriginRecord, OriginBlock);
CREATE INDEX MemoryFederationSubmission ON MemoryFederationGrants (SessionId, SubmissionKey, Mode, State);
CREATE INDEX GatewayCallOwnerRun ON GatewayCalls (OwnerRun) WHERE OwnerRun IS NOT NULL;
CREATE INDEX GatewayAttemptTime ON GatewayAttempts (CreatedMs, Sequence);
CREATE INDEX GatewayAttemptState ON GatewayAttempts (State, Sequence);
CREATE INDEX GatewayQuotaScope ON GatewayReservations (GroupId, Metric, Unit, Currency, Status);
CREATE INDEX ResearchSessionRequests ON ResearchRequests (SessionId, AccountId);
CREATE INDEX SelectorAccount ON ModelSelectorSamples (AccountId, ParentId);
CREATE INDEX SelectorWorkflow ON ModelSelectorSamples (WorkflowJob, WorkflowStep, ParentId);
CREATE UNIQUE INDEX SelectorAttemptIdentity ON ModelSelectorSamples (SelectorAttempt);
CREATE UNIQUE INDEX GatewayRemoteIdentity ON GatewayRemoteOperations (json_extract(Body,'$.operation.origin.driver'), json_extract(Body,'$.operation.origin.instance.id'), json_extract(Body,'$.operation.origin.instance.revision'), json_extract(Body,'$.operation.remoteId'));
CREATE UNIQUE INDEX SummaryProgramActive ON SummaryPrograms (RunId) WHERE State='active';
CREATE INDEX ModelCallsByPrincipal ON ModelCalls (PrincipalId, CreatedAt, Id);
CREATE INDEX PrincipalKeysByPrincipal ON PrincipalKeys (PrincipalId, CreatedAt);
CREATE INDEX AttentionItemsBySession ON AttentionItems (SessionId, Kind);
CREATE VIEW AttentionSessions AS
SELECT Id AS SessionId, State AS SessionState, WorkspaceId,
       json_extract(Snapshot, '$.recipe.id') AS RecipeId,
       json_extract(Snapshot, '$.recipe.revision') AS RecipeRevision
FROM Sessions;
CREATE VIEW AttentionDesired AS
-- Approvals of a Run that still runs.
SELECT 'approval' AS SourceKind, a.Id AS SourceId, 'approval' AS Kind, 'approval.pending' AS Reason,
       json_object('kind', 'approval', 'sessionId', a.SessionId, 'approvalId', a.Id, 'runId', a.RunId) AS Subject,
       a.SessionId, s.WorkspaceId, s.RecipeId, s.RecipeRevision, NULL AS TriggerId
FROM Approvals a JOIN AttentionSessions s ON s.SessionId = a.SessionId JOIN Runs r ON r.Id = a.RunId
WHERE a.State = 'pending' AND r.State IN ('queued','running','awaitingPermission')
UNION ALL
-- Approvals of a sub-agent execution that has not ended.
SELECT 'agentApproval', a.Id, 'approval', 'agentApproval.pending',
       json_object('kind', 'approval', 'sessionId', a.SessionId, 'approvalId', a.Id, 'agentId', a.AgentId, 'executionId', a.ExecutionId),
       a.SessionId, s.WorkspaceId, s.RecipeId, s.RecipeRevision, NULL
FROM AgentApprovals a JOIN AttentionSessions s ON s.SessionId = a.SessionId JOIN AgentExecutions e ON e.Id = a.ExecutionId
WHERE a.State = 'pending' AND a.Consumed = 0 AND e.State IN ('queued','running','waitingApproval','paused')
UNION ALL
-- Approvals of a workflow effect whose Run still runs.
SELECT 'workflowApproval', a.Id, 'approval', 'workflowApproval.pending',
       json_object('kind', 'approval', 'sessionId', a.SessionId, 'approvalId', a.Id, 'runId', a.RunId, 'jobId', a.JobId),
       a.SessionId, s.WorkspaceId, s.RecipeId, s.RecipeRevision, NULL
FROM WorkflowApprovals a JOIN AttentionSessions s ON s.SessionId = a.SessionId JOIN Runs r ON r.Id = a.RunId
WHERE a.State = 'pending' AND a.Consumed = 0 AND r.State IN ('queued','running','awaitingPermission')
UNION ALL
-- A trigger occurrence that missed its window waits for a run or skip decision.
SELECT 'triggerFire', f.Id, 'decision', 'triggerFire.missed',
       CASE WHEN f.SessionId IS NULL
            THEN json_object('kind', 'triggerFire', 'triggerId', f.TriggerId, 'fireId', f.Id)
            ELSE json_object('kind', 'triggerFire', 'triggerId', f.TriggerId, 'fireId', f.Id, 'sessionId', f.SessionId) END,
       f.SessionId, json_extract(d.Body, '$.workspaceId'), json_extract(d.Body, '$.recipe.id'),
       json_extract(d.Body, '$.recipe.revision'), f.TriggerId
FROM TriggerFires f JOIN TriggerDefinitions d ON d.TriggerId = f.TriggerId AND d.Revision = f.Revision
WHERE f.State = 'missed'
UNION ALL
-- A missed one-shot Session cron waits for a run or skip decision.
SELECT 'sessionCron', c.Id, 'decision', 'sessionCron.missed',
       json_object('kind', 'sessionCron', 'sessionId', c.SessionId, 'cronId', c.Id),
       c.SessionId, s.WorkspaceId, s.RecipeId, s.RecipeRevision, NULL
FROM SessionCrons c JOIN AttentionSessions s ON s.SessionId = c.SessionId
WHERE c.State = 'missed' AND c.Decision IS NULL
UNION ALL
-- Model candidates of a running Run that wait for a manual choice.
SELECT 'modelSelection', m.AttemptId, 'decision', 'modelSelection.pending',
       json_object('kind', 'modelSelection', 'sessionId', r.SessionId, 'attemptId', m.AttemptId, 'runId', r.Id),
       r.SessionId, s.WorkspaceId, s.RecipeId, s.RecipeRevision, NULL
FROM ModelCandidateSelections m JOIN ModelCandidateRunAnchors x ON x.AttemptId = m.AttemptId
JOIN Runs r ON r.Id = x.RunId JOIN AttentionSessions s ON s.SessionId = r.SessionId
WHERE json_extract(m.Body, '$.policy.kind') = 'manual' AND json_extract(m.Body, '$.candidateId') IS NULL
  AND r.State IN ('queued','running','awaitingPermission')
UNION ALL
-- Runs: an unknown effect, an interruption not yet retried in an open Session, or an outcome.
SELECT 'run', r.Id,
       CASE r.State WHEN 'reconcileRequired' THEN 'reconcile' ELSE r.State END, 'run.' || r.State,
       json_object('kind', 'run', 'sessionId', r.SessionId, 'runId', r.Id),
       r.SessionId, s.WorkspaceId, s.RecipeId, s.RecipeRevision, NULL
FROM Runs r JOIN AttentionSessions s ON s.SessionId = r.SessionId
WHERE r.State IN ('reconcileRequired','failed','completed')
   OR (r.State = 'interrupted' AND s.SessionState <> 'closed'
       AND NOT EXISTS (SELECT 1 FROM Runs n WHERE n.SessionId = r.SessionId AND json_extract(n.Request, '$.attemptOf') = r.Id))
UNION ALL
SELECT 'agentExecution', e.Id,
       CASE e.State WHEN 'reconcileRequired' THEN 'reconcile' ELSE e.State END, 'agentExecution.' || e.State,
       json_object('kind', 'agentExecution', 'sessionId', e.SessionId, 'agentId', e.AgentId, 'executionId', e.Id),
       e.SessionId, s.WorkspaceId, s.RecipeId, s.RecipeRevision, NULL
FROM AgentExecutions e JOIN AttentionSessions s ON s.SessionId = e.SessionId
WHERE e.State IN ('reconcileRequired','failed','completed')
   OR (e.State = 'interrupted' AND s.SessionState <> 'closed')
UNION ALL
SELECT 'job', j.Id,
       CASE j.State WHEN 'reconcileRequired' THEN 'reconcile' ELSE j.State END, 'job.' || j.State,
       json_object('kind', 'job', 'sessionId', j.SessionId, 'jobId', j.Id),
       j.SessionId, s.WorkspaceId, s.RecipeId, s.RecipeRevision, NULL
FROM Jobs j JOIN AttentionSessions s ON s.SessionId = j.SessionId
WHERE j.State IN ('reconcileRequired','failed','completed')
   OR (j.State = 'interrupted' AND s.SessionState <> 'closed');
CREATE TRIGGER AttentionRunInserted AFTER INSERT ON Runs BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('run', NEW.Id);
  -- A new attempt ends the interruption it retries.
  INSERT OR IGNORE INTO AttentionDirty
  SELECT 'run', json_extract(NEW.Request, '$.attemptOf') WHERE json_extract(NEW.Request, '$.attemptOf') IS NOT NULL;
END;
CREATE TRIGGER AttentionRunChanged AFTER UPDATE OF State ON Runs BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('run', NEW.Id);
  INSERT OR IGNORE INTO AttentionDirty SELECT 'approval', Id FROM Approvals WHERE RunId = NEW.Id;
  INSERT OR IGNORE INTO AttentionDirty SELECT 'workflowApproval', Id FROM WorkflowApprovals WHERE RunId = NEW.Id;
  INSERT OR IGNORE INTO AttentionDirty SELECT 'modelSelection', AttemptId FROM ModelCandidateRunAnchors WHERE RunId = NEW.Id;
END;
CREATE TRIGGER AttentionRunDeleted AFTER DELETE ON Runs BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('run', OLD.Id);
END;
CREATE TRIGGER AttentionExecutionWritten AFTER INSERT ON AgentExecutions BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('agentExecution', NEW.Id);
END;
CREATE TRIGGER AttentionExecutionChanged AFTER UPDATE OF State ON AgentExecutions BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('agentExecution', NEW.Id);
  INSERT OR IGNORE INTO AttentionDirty SELECT 'agentApproval', Id FROM AgentApprovals WHERE ExecutionId = NEW.Id;
END;
CREATE TRIGGER AttentionExecutionDeleted AFTER DELETE ON AgentExecutions BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('agentExecution', OLD.Id);
END;
CREATE TRIGGER AttentionJobWritten AFTER INSERT ON Jobs BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('job', NEW.Id);
END;
CREATE TRIGGER AttentionJobChanged AFTER UPDATE OF State ON Jobs BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('job', NEW.Id);
END;
CREATE TRIGGER AttentionJobDeleted AFTER DELETE ON Jobs BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('job', OLD.Id);
END;
CREATE TRIGGER AttentionFireWritten AFTER INSERT ON TriggerFires BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('triggerFire', NEW.Id);
END;
CREATE TRIGGER AttentionFireChanged AFTER UPDATE OF State, SessionId ON TriggerFires BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('triggerFire', NEW.Id);
END;
CREATE TRIGGER AttentionFireDeleted AFTER DELETE ON TriggerFires BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('triggerFire', OLD.Id);
END;
CREATE TRIGGER AttentionCronWritten AFTER INSERT ON SessionCrons BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('sessionCron', NEW.Id);
END;
CREATE TRIGGER AttentionCronChanged AFTER UPDATE OF State, Decision ON SessionCrons BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('sessionCron', NEW.Id);
END;
CREATE TRIGGER AttentionCronDeleted AFTER DELETE ON SessionCrons BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('sessionCron', OLD.Id);
END;
CREATE TRIGGER AttentionSelectionWritten AFTER INSERT ON ModelCandidateSelections BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('modelSelection', NEW.AttemptId);
END;
CREATE TRIGGER AttentionSelectionChanged AFTER UPDATE OF Body ON ModelCandidateSelections BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('modelSelection', NEW.AttemptId);
END;
CREATE TRIGGER AttentionSelectionAnchored AFTER INSERT ON ModelCandidateRunAnchors BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('modelSelection', NEW.AttemptId);
END;
CREATE TRIGGER AttentionSessionChanged AFTER UPDATE OF State ON Sessions BEGIN
  INSERT OR IGNORE INTO AttentionDirty SELECT 'run', Id FROM Runs WHERE SessionId = NEW.Id AND State = 'interrupted';
  INSERT OR IGNORE INTO AttentionDirty
  SELECT 'agentExecution', Id FROM AgentExecutions WHERE SessionId = NEW.Id AND State = 'interrupted';
  INSERT OR IGNORE INTO AttentionDirty SELECT 'job', Id FROM Jobs WHERE SessionId = NEW.Id AND State = 'interrupted';
END;
CREATE TRIGGER JobAdmissionClearedOnStateChange
AFTER UPDATE OF State ON Jobs
WHEN NEW.State <> 'queued' AND NEW.Admission IS NOT NULL
BEGIN
    UPDATE Jobs SET Admission = NULL WHERE Id = NEW.Id;
END;
CREATE UNIQUE INDEX WorktreeLiveName ON Worktrees (WorkspaceId, Name) WHERE State IN ('creating','ready','removing');
CREATE UNIQUE INDEX WorktreeHolder ON Sessions (WorktreeId) WHERE WorktreeId IS NOT NULL AND State <> 'closed';
CREATE INDEX RecipeMembersFamily ON RecipeMembers(Family);
CREATE INDEX AgentCompactionsAgent ON AgentCompactions (AgentId, Sequence);
CREATE INDEX AgentCompactionAttemptsAgent ON AgentCompactionAttempts (AgentId, Sequence);
CREATE INDEX PermissionRulesByWorkspace ON PermissionRules (WorkspaceId);
CREATE INDEX MemoryGenerationsLineage ON MemoryGenerations (Lineage);
CREATE INDEX MemoryIndexChunksSource ON MemoryIndexChunks (Lineage, Source, RowDigest, Bytes);
CREATE INDEX MemoryIndexChunksId ON MemoryIndexChunks (Id);
CREATE VIEW MemoryGenerationChunks AS
  SELECT s.GenerationId, c.Lineage, c.Id, c.SourceId, c.Body, c.Bytes, c.RowDigest, c.Written
  FROM MemoryGenerationSources s
  JOIN MemoryGenerations g ON g.Id = s.GenerationId
  JOIN MemoryIndexChunks c ON c.Lineage = g.Lineage AND c.Source = s.Source;
CREATE INDEX SessionApprovalState ON ExecutionApprovals(SessionId,State);
CREATE VIEW Approvals AS SELECT Id,SessionId,RunId,CallId,Body,State,Decider,Hook FROM ExecutionApprovals WHERE OwnerKind='run';
CREATE VIEW AgentApprovals AS SELECT Id,SessionId,AgentId,ExecutionId,Epoch,CallId,Body,State,Consumed,Decider,Hook FROM ExecutionApprovals WHERE OwnerKind='agent';
CREATE VIEW WorkflowApprovals AS SELECT Id,SessionId,RunId,JobId,StepPath,Attempt,CallId,Body,State,Consumed,Decider,Hook FROM ExecutionApprovals WHERE OwnerKind='workflow';
CREATE TRIGGER AttentionApprovalWritten AFTER INSERT ON ExecutionApprovals BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES (NEW.AttentionKind, NEW.Id);
END;
CREATE TRIGGER AttentionApprovalChanged AFTER UPDATE OF State,Consumed ON ExecutionApprovals BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES (NEW.AttentionKind, NEW.Id);
END;
CREATE TRIGGER AttentionApprovalDeleted AFTER DELETE ON ExecutionApprovals BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES (OLD.AttentionKind, OLD.Id);
END;
CREATE INDEX WorkflowWaitDeadlines ON WorkflowWaits (State, DeadlineMs, WakeMs);
CREATE UNIQUE INDEX RunApprovalCall ON ExecutionApprovals(RunId,CallId) WHERE OwnerKind='run' AND State!='expired';
CREATE UNIQUE INDEX AgentApprovalCall ON ExecutionApprovals(AgentId,ExecutionId,CallId,Epoch) WHERE OwnerKind='agent' AND State!='expired';
CREATE UNIQUE INDEX WorkflowApprovalCall ON ExecutionApprovals(JobId,StepPath,CallId,Attempt) WHERE OwnerKind='workflow' AND State!='expired';
CREATE VIEW UnresolvedToolAttempts AS
  SELECT 'run' AS OwnerKind, RunId AS OwnerId, CallId, Intent AS Request, NULL AS Sequence
  FROM Calls WHERE DispatchRunId IS NOT NULL AND Result IS NULL AND Effect='reconcile'
  UNION ALL
  SELECT 'agent',ExecutionId,Id,Request,Sequence FROM AgentActivities
  WHERE Kind='tool' AND Dispatched=1 AND Result IS NULL AND SideEffect!='none'
  UNION ALL
  SELECT 'workflow',JobId,Id,Request,Sequence FROM WorkflowActivities
  WHERE Kind='tool' AND Dispatched=1 AND Result IS NULL AND SideEffect!='none';
CREATE VIEW RecoverableApprovalTurns AS
  SELECT t.RunId,r.SessionId FROM RunApprovalTurns t
  JOIN Runs r ON r.Id=t.RunId JOIN Sessions s ON s.Id=r.SessionId
  WHERE r.State IN ('queued','running','awaitingPermission') AND s.State IN ('active','paused','pausing')
    AND EXISTS(SELECT 1 FROM Approvals a WHERE a.RunId=t.RunId AND a.CallId=t.CallId AND a.State!='expired')
    AND NOT EXISTS(SELECT 1 FROM RunCancelIntents c WHERE c.RunId=t.RunId)
    AND NOT EXISTS(SELECT 1 FROM Calls c WHERE c.RunId=t.RunId AND c.DispatchRunId IS NOT NULL AND c.Result IS NULL)
    AND NOT EXISTS(SELECT 1 FROM BudgetSamples b WHERE b.Owner='run:'||t.RunId AND b.OutputTokens IS NULL);
CREATE VIEW GatewayCallPrincipals AS
SELECT c.Id, CASE json_extract(c.Body,'$.spec.intent.owner.kind')
    WHEN 'client' THEN json_extract(c.Body,'$.spec.intent.owner.principalId')
    ELSE s.PrincipalId END AS PrincipalId
FROM GatewayCalls c LEFT JOIN Sessions s ON s.Id=json_extract(c.Body,'$.spec.intent.owner.sessionId');
CREATE TRIGGER CaptureGatewayPrincipal AFTER INSERT ON GatewayCalls BEGIN
    UPDATE GatewayCalls SET AccountingPrincipal=(SELECT PrincipalId FROM GatewayCallPrincipals WHERE Id=NEW.Id) WHERE Id=NEW.Id;
END;
CREATE INDEX BudgetRunsByAccount ON RunBudgetLinks(AccountId,RunId);
CREATE VIEW WorkflowAccountSamples AS
SELECT l.AccountId,j.Id AS JobId,a.StepPath,a.Id AS ReservationId,
       a.ReservedTokens,a.OutputTokens,1 AS Turns
FROM RunBudgetLinks l JOIN Jobs j ON j.RunId=l.RunId
JOIN WorkflowActivities a ON a.JobId=j.Id WHERE a.Kind='model'
UNION ALL
SELECT l.AccountId,j.Id,s.WorkflowStep,s.Id,s.ReservedTokens,s.OutputTokens,0
FROM RunBudgetLinks l JOIN Jobs j ON j.RunId=l.RunId
JOIN ModelSelectorSamples s ON s.WorkflowJob=j.Id WHERE s.Released=0;
CREATE TRIGGER ReleaseJobExecutionPermit AFTER UPDATE OF State ON Jobs
WHEN NEW.State NOT IN ('running','reconcileRequired')
BEGIN DELETE FROM JobExecutionPermits WHERE JobId=NEW.Id; END;
CREATE VIEW GatewayAccountOrigins(CallId,AccountId) AS
SELECT c.Id, CASE json_extract(c.Body,'$.spec.intent.owner.kind')
    WHEN 'agent' THEN 'agent:'||json_extract(c.Body,'$.spec.intent.owner.executionId')
    ELSE l.AccountId END
FROM GatewayCalls c LEFT JOIN Jobs j ON json_extract(c.Body,'$.spec.intent.owner.kind') IN ('workflow','job') AND j.Id=json_extract(c.Body,'$.spec.intent.owner.jobId')
LEFT JOIN RunBudgetLinks l ON l.RunId=coalesce(j.RunId,json_extract(c.Body,'$.spec.intent.owner.runId'));
CREATE INDEX GatewayAccountingOwner ON GatewayAccountingOwners(AccountId,CallId);
CREATE TRIGGER CaptureGatewayAccounting AFTER UPDATE OF AccountingPrincipal ON GatewayCalls
WHEN json_extract(NEW.Body,'$.spec.intent.owner.kind') <> 'anonymous'
BEGIN
    INSERT INTO GatewayAccountingOwners
    WITH RECURSIVE chain(AccountId) AS (
        SELECT AccountId FROM GatewayAccountOrigins WHERE CallId=NEW.Id AND AccountId IS NOT NULL
        UNION SELECT h.ParentAccount FROM chain JOIN BudgetHolds h ON h.ChildAccount=chain.AccountId
    )
    SELECT NEW.Id,AccountId FROM chain
    UNION SELECT NEW.Id,'principal:'||NEW.AccountingPrincipal WHERE NEW.AccountingPrincipal IS NOT NULL
    UNION SELECT NEW.Id,'session:'||json_extract(NEW.Body,'$.spec.intent.owner.sessionId') WHERE json_extract(NEW.Body,'$.spec.intent.owner.sessionId') IS NOT NULL
    UNION SELECT NEW.Id,'job:'||json_extract(NEW.Body,'$.spec.intent.owner.jobId') WHERE json_extract(NEW.Body,'$.spec.intent.owner.kind') IN ('workflow','job')
    UNION SELECT NEW.Id,'workflowStep:'||json_array(json_extract(NEW.Body,'$.spec.intent.owner.jobId'),json_extract(NEW.Body,'$.spec.intent.owner.stepId')) WHERE json_extract(NEW.Body,'$.spec.intent.owner.kind')='workflow';
END;
CREATE VIEW ExecutionUsageFacts AS
SELECT o.AccountId,a.Id AS AttemptId,a.State,f.Metric,f.Unit,f.Currency,f.Quantity,f.Provenance,f.IncludedIn
FROM GatewayAccountingOwners o JOIN GatewayAttempts a ON a.CallId=o.CallId
LEFT JOIN GatewayUsageFacts f ON f.AttemptId=a.Id;
CREATE TRIGGER AttentionReconcile AFTER INSERT ON AttentionDirty BEGIN
  -- The object no longer needs an item: remove it.
  UPDATE AttentionCounter SET Sequence = Sequence + 1
  WHERE EXISTS (SELECT 1 FROM AttentionItems i WHERE i.SourceKind = NEW.SourceKind AND i.SourceId = NEW.SourceId)
    AND NOT EXISTS (SELECT 1 FROM AttentionDesired d WHERE d.SourceKind = NEW.SourceKind AND d.SourceId = NEW.SourceId);
  INSERT INTO AttentionEvents(Sequence, EventKind, ItemId, SessionId, WorkspaceId, RecipeId, RecipeRevision, TriggerId)
  SELECT (SELECT Sequence FROM AttentionCounter), 'attention.removed', i.Id, i.SessionId, i.WorkspaceId, i.RecipeId,
         i.RecipeRevision, i.TriggerId
  FROM AttentionItems i
  WHERE i.SourceKind = NEW.SourceKind AND i.SourceId = NEW.SourceId
    AND NOT EXISTS (SELECT 1 FROM AttentionDesired d WHERE d.SourceKind = NEW.SourceKind AND d.SourceId = NEW.SourceId);
  DELETE FROM AttentionItems
  WHERE SourceKind = NEW.SourceKind AND SourceId = NEW.SourceId
    AND NOT EXISTS (SELECT 1 FROM AttentionDesired d WHERE d.SourceKind = NEW.SourceKind AND d.SourceId = NEW.SourceId);
  -- The object needs a new or different item: write it under the next sequence.
  UPDATE AttentionCounter SET Sequence = Sequence + 1
  WHERE EXISTS (
    SELECT 1 FROM AttentionDesired d
    WHERE d.SourceKind = NEW.SourceKind AND d.SourceId = NEW.SourceId
      AND NOT EXISTS (SELECT 1 FROM AttentionItems i WHERE i.SourceKind = d.SourceKind AND i.SourceId = d.SourceId
                      AND i.Kind = d.Kind AND i.Reason = d.Reason));
  INSERT INTO AttentionEvents(Sequence, EventKind, ItemId, ItemKind, Reason, Subject, SessionId, WorkspaceId, RecipeId,
                              RecipeRevision, TriggerId, SessionSequence, CreatedAt)
  SELECT (SELECT Sequence FROM AttentionCounter), 'attention.upserted', d.SourceKind || ':' || d.SourceId, d.Kind,
         d.Reason, d.Subject, d.SessionId, d.WorkspaceId, d.RecipeId, d.RecipeRevision, d.TriggerId,
         (SELECT Seq FROM Sessions WHERE Id = d.SessionId), strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
  FROM AttentionDesired d
  WHERE d.SourceKind = NEW.SourceKind AND d.SourceId = NEW.SourceId
    AND NOT EXISTS (SELECT 1 FROM AttentionItems i WHERE i.SourceKind = d.SourceKind AND i.SourceId = d.SourceId
                    AND i.Kind = d.Kind AND i.Reason = d.Reason);
  DELETE FROM AttentionItems
  WHERE Id = NEW.SourceKind || ':' || NEW.SourceId
    AND EXISTS (SELECT 1 FROM AttentionEvents e
                WHERE e.Sequence = (SELECT Sequence FROM AttentionCounter) AND e.EventKind = 'attention.upserted'
                  AND e.ItemId = NEW.SourceKind || ':' || NEW.SourceId);
  INSERT INTO AttentionItems(Id, SourceKind, SourceId, Kind, Reason, Subject, SessionId, WorkspaceId, RecipeId,
                                        RecipeRevision, TriggerId, SessionSequence, Sequence, CreatedAt)
  SELECT e.ItemId, NEW.SourceKind, NEW.SourceId, e.ItemKind, e.Reason, e.Subject, e.SessionId, e.WorkspaceId,
         e.RecipeId, e.RecipeRevision, e.TriggerId, e.SessionSequence, e.Sequence, e.CreatedAt
  FROM AttentionEvents e
  WHERE e.Sequence = (SELECT Sequence FROM AttentionCounter) AND e.EventKind = 'attention.upserted'
    AND e.ItemId = NEW.SourceKind || ':' || NEW.SourceId;
  -- Readers older than the retained events list again.
  DELETE FROM AttentionEvents WHERE Sequence <= (SELECT Sequence FROM AttentionCounter) - 10000;
  DELETE FROM AttentionDirty WHERE SourceKind = NEW.SourceKind AND SourceId = NEW.SourceId;
END;
