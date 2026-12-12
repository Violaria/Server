-- The schema of a new store, at version `Baseline` in src/lib.rs.
CREATE TABLE "AgentAcceptances" (
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "IdemKey" TEXT NOT NULL,
  "RequestHash" TEXT NOT NULL,
  "Body" TEXT NOT NULL,
  PRIMARY KEY ("SessionId", "IdemKey")
);
CREATE TABLE "AgentActivities" (
  "Sequence" INTEGER PRIMARY KEY AUTOINCREMENT,
  "AgentId" TEXT NOT NULL REFERENCES "Agents" ("Id"),
  "ExecutionId" TEXT NOT NULL REFERENCES "AgentExecutions" ("Id"),
  "Id" TEXT NOT NULL,
  "Kind" TEXT NOT NULL CHECK ("Kind" IN ('Model','Tool')),
  "State" TEXT NOT NULL CHECK ("State" IN ('Running','Completed','Interrupted')),
  "Attempt" INTEGER NOT NULL CHECK ("Attempt" BETWEEN 1 AND 2147483647),
  "Request" TEXT NOT NULL,
  "Result" TEXT,
  "ReservedTokens" INTEGER NOT NULL DEFAULT 0 CHECK ("ReservedTokens">=0),
  "OutputTokens" INTEGER CHECK ("OutputTokens">=0),
  "StartedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  "UpdatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  "SideEffect" TEXT NOT NULL DEFAULT 'None' CHECK ("SideEffect" IN ('None','Idempotent','Reconcile')),
  "Preview" TEXT,
  "Dispatched" INTEGER NOT NULL DEFAULT 0 CHECK ("Dispatched" IN (0, 1)),
  "ApprovalId" TEXT,
  "ReconciliationNote" TEXT,
  "Capture" INTEGER CHECK ("Capture" IN (0, 1)),
  CHECK (("Kind"='Tool')=("Capture" IS NOT NULL)),
  UNIQUE ("AgentId", "ExecutionId", "Kind", "Id")
);
CREATE TABLE "AgentApprovalTurns" (
  "ExecutionId" TEXT PRIMARY KEY REFERENCES "AgentExecutions"("Id") ON DELETE CASCADE,
  "CallId" TEXT NOT NULL,
  "Calls" TEXT NOT NULL,
  "Snapshot" TEXT NOT NULL
);
CREATE TABLE "AgentBudgetAccounts" (
  "Id" TEXT PRIMARY KEY,
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "LimitTokens" INTEGER NOT NULL CHECK ("LimitTokens">0),
  "OwnTokens" INTEGER NOT NULL DEFAULT 0 CHECK ("OwnTokens">=0),
  "ReservedTokens" INTEGER NOT NULL DEFAULT 0 CHECK ("ReservedTokens">=0),
  "DelegatedTokens" INTEGER NOT NULL DEFAULT 0 CHECK ("DelegatedTokens">=0),
  "Turns" INTEGER NOT NULL DEFAULT 0 CHECK ("Turns">=0),
  "DeadlineAt" TEXT NOT NULL,
  "MaxTurns" INTEGER NOT NULL DEFAULT 0 CHECK ("MaxTurns">=0),
  "Closed" INTEGER NOT NULL DEFAULT 0 CHECK ("Closed" IN (0, 1)),
  CHECK ("OwnTokens"+"ReservedTokens"+"DelegatedTokens"<="LimitTokens")
);
CREATE TABLE "AgentCompactionAttempts" (
  "Sequence" INTEGER PRIMARY KEY AUTOINCREMENT,
  "AgentId" TEXT NOT NULL REFERENCES "Agents" ("Id"),
  "ExecutionId" TEXT NOT NULL REFERENCES "AgentExecutions" ("Id"),
  "Id" TEXT NOT NULL UNIQUE,
  "State" TEXT NOT NULL CHECK ("State" IN ('Started', 'Failed', 'Committed')),
  "ErrorCode" TEXT,
  "WindowTokens" INTEGER,
  "WindowSource" TEXT
);
CREATE TABLE "AgentCompactions" (
  "Sequence" INTEGER PRIMARY KEY AUTOINCREMENT,
  "AgentId" TEXT NOT NULL REFERENCES "Agents" ("Id"),
  "ExecutionId" TEXT NOT NULL REFERENCES "AgentExecutions" ("Id"),
  "Id" TEXT NOT NULL UNIQUE,
  "ThroughOrdinal" INTEGER NOT NULL,
  "Body" TEXT NOT NULL,
  "CreatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
CREATE TABLE "AgentControls" (
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "IdemKey" TEXT NOT NULL,
  "RequestHash" TEXT NOT NULL,
  "Body" TEXT NOT NULL,
  PRIMARY KEY ("SessionId", "IdemKey")
);
CREATE TABLE "AgentExecutions" (
  "Ordinal" INTEGER PRIMARY KEY AUTOINCREMENT,
  "Id" TEXT NOT NULL UNIQUE,
  "AgentId" TEXT NOT NULL REFERENCES "Agents" ("Id"),
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "State" TEXT NOT NULL CHECK ("State" IN ('Queued','Running','WaitingApproval','Paused','Completed','Failed','Cancelled','Interrupted','ReconcileRequired')),
  "OriginKind" TEXT NOT NULL,
  "OriginId" TEXT,
  "Body" TEXT NOT NULL,
  "Epoch" INTEGER NOT NULL DEFAULT 1 CHECK ("Epoch" BETWEEN 1 AND 2147483647)
, "Authority" TEXT, "AdmittedAccess" TEXT);
CREATE TABLE "AgentInbox" (
  "Sequence" INTEGER PRIMARY KEY AUTOINCREMENT,
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "AgentId" TEXT NOT NULL REFERENCES "Agents" ("Id"),
  "Id" TEXT NOT NULL UNIQUE,
  "IdemKey" TEXT NOT NULL,
  "RequestHash" TEXT NOT NULL,
  "Bytes" INTEGER NOT NULL CHECK ("Bytes">0),
  "State" TEXT NOT NULL CHECK ("State" IN ('Queued','Consumed')),
  "Body" TEXT NOT NULL,
  UNIQUE ("AgentId", "IdemKey")
);
CREATE TABLE "AgentMessages" (
  "Ordinal" INTEGER PRIMARY KEY AUTOINCREMENT,
  "AgentId" TEXT NOT NULL REFERENCES "Agents" ("Id"),
  "ExecutionId" TEXT NOT NULL REFERENCES "AgentExecutions" ("Id"),
  "Id" TEXT NOT NULL,
  "Body" TEXT NOT NULL,
  UNIQUE ("AgentId", "Id")
);
CREATE TABLE "AgentNotifications" (
  "ExecutionId" TEXT PRIMARY KEY REFERENCES "AgentExecutions" ("Id"),
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "OriginKind" TEXT NOT NULL,
  "OriginId" TEXT,
  "Body" TEXT NOT NULL,
  "Consumed" INTEGER NOT NULL DEFAULT 0 CHECK ("Consumed" IN (0, 1))
);
CREATE TABLE "AgentStopIntents" (
  "ExecutionId" TEXT PRIMARY KEY REFERENCES "AgentExecutions" ("Id")
);
CREATE TABLE "AgentTeams" (
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "Name" TEXT NOT NULL,
  "Description" TEXT,
  "IdemKey" TEXT NOT NULL,
  "Ended" INTEGER NOT NULL DEFAULT 0 CHECK ("Ended" IN (0, 1)),
  "CreatedAt" TEXT NOT NULL,
  PRIMARY KEY ("SessionId", "Name")
);
CREATE TABLE "Agents" (
  "Id" TEXT PRIMARY KEY,
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "ParentAgentId" TEXT REFERENCES "Agents" ("Id"),
  "Name" TEXT,
  "Body" TEXT NOT NULL,
  "Snapshot" TEXT NOT NULL,
  UNIQUE ("SessionId", "Name")
);
CREATE TABLE "Artifacts" (
  "Id" TEXT PRIMARY KEY,
  "SessionId" TEXT REFERENCES "Sessions" ("Id"),
  "CallId" TEXT REFERENCES "ModelCalls" ("Id"),
  "Sha256" TEXT NOT NULL,
  "Size" INTEGER NOT NULL,
  "Body" TEXT NOT NULL,
  CHECK (("SessionId" IS NULL) <> ("CallId" IS NULL))
);
CREATE TABLE "AttentionCounter" (
  "Id" INTEGER PRIMARY KEY CHECK ("Id" = 1),
  "Sequence" INTEGER NOT NULL
);
INSERT INTO "AttentionCounter" VALUES(1,0);
CREATE TABLE "AttentionDirty" (
  "SourceKind" TEXT NOT NULL,
  "SourceId" TEXT NOT NULL,
  PRIMARY KEY ("SourceKind", "SourceId")
);
CREATE TABLE "AttentionEvents" (
  "Sequence" INTEGER PRIMARY KEY,
  "EventKind" TEXT NOT NULL CHECK ("EventKind" IN ('Attention.Upserted','Attention.Removed')),
  "ItemId" TEXT NOT NULL,
  "PrincipalId" TEXT,
  "ItemKind" TEXT,
  "Reason" TEXT,
  "Subject" TEXT,
  "SessionId" TEXT,
  "WorkspaceId" TEXT,
  "RecipeId" TEXT,
  "RecipeRevision" INTEGER,
  "TriggerId" TEXT,
  "SessionSequence" INTEGER,
  "CreatedAt" TEXT
);
CREATE TABLE "AttentionItems" (
  "Id" TEXT PRIMARY KEY,
  "SourceKind" TEXT NOT NULL,
  "SourceId" TEXT NOT NULL,
  "Kind" TEXT NOT NULL CHECK ("Kind" IN ('Approval','Decision','Reconcile','Interrupted','Failed','Completed')),
  "Reason" TEXT NOT NULL,
  "Subject" TEXT NOT NULL,
  "SessionId" TEXT,
  "WorkspaceId" TEXT,
  "RecipeId" TEXT,
  "RecipeRevision" INTEGER,
  "TriggerId" TEXT,
  "SessionSequence" INTEGER,
  "Sequence" INTEGER NOT NULL,
  "CreatedAt" TEXT NOT NULL,
  UNIQUE ("SourceKind", "SourceId")
);
CREATE TABLE "AttentionSeen" (
  "PrincipalId" TEXT NOT NULL,
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "Cursor" INTEGER NOT NULL CHECK ("Cursor" >= 0),
  PRIMARY KEY ("PrincipalId", "SessionId")
);
CREATE TABLE "AutomaticCompactionAttempts" (
  "Ordinal" INTEGER PRIMARY KEY AUTOINCREMENT,
  "Id" TEXT NOT NULL UNIQUE,
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "RunId" TEXT NOT NULL REFERENCES "Runs" ("Id"),
  "State" TEXT NOT NULL,
  "Body" TEXT NOT NULL
);
CREATE TABLE "AutomaticCompactionState" (
  "SessionId" TEXT PRIMARY KEY REFERENCES "Sessions" ("Id"),
  "ConsecutiveFailures" INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE "BudgetHolds" (
  "ChildAccount" TEXT PRIMARY KEY REFERENCES "AgentBudgetAccounts" ("Id"),
  "ParentAccount" TEXT NOT NULL REFERENCES "AgentBudgetAccounts" ("Id"),
  "Allowance" INTEGER NOT NULL CHECK ("Allowance">0),
  "Settled" INTEGER NOT NULL DEFAULT 0 CHECK ("Settled" IN (0, 1)),
  CHECK ("ChildAccount"!="ParentAccount")
);
CREATE TABLE "BudgetSamples" (
  "AccountId" TEXT NOT NULL REFERENCES "AgentBudgetAccounts" ("Id"),
  "Id" TEXT NOT NULL,
  "Owner" TEXT NOT NULL,
  "Kind" TEXT NOT NULL CHECK ("Kind" IN ('Main','Summary')),
  "ReservedTokens" INTEGER NOT NULL CHECK ("ReservedTokens">0),
  "OutputTokens" INTEGER CHECK ("OutputTokens">=0 AND "OutputTokens"<="ReservedTokens"),
  "ResultDigest" TEXT,
  PRIMARY KEY ("AccountId", "Id"),
  UNIQUE ("Owner", "Id"),
  CHECK (("OutputTokens" IS NULL)=("ResultDigest" IS NULL))
);
CREATE TABLE CachedContents (
  SessionId TEXT NOT NULL REFERENCES Sessions (Id),
  Binding TEXT NOT NULL,
  InstanceId TEXT NOT NULL,
  InstanceRevision INTEGER NOT NULL,
  Digest TEXT NOT NULL,
  Name TEXT,
  Tokens INTEGER NOT NULL DEFAULT 0,
  TtlSeconds INTEGER NOT NULL,
  ExpiresAt INTEGER NOT NULL,
  PRIMARY KEY (SessionId, Binding)
);
CREATE TABLE "Calls" (
  "RunId" TEXT NOT NULL REFERENCES "Runs" ("Id"),
  "CallId" TEXT NOT NULL,
  "Intent" TEXT NOT NULL,
  "Effect" TEXT NOT NULL,
  "Result" TEXT,
  "Capture" INTEGER NOT NULL CHECK ("Capture" IN (0, 1)), "DispatchRunId" TEXT, "OutcomeUnknown" INTEGER NOT NULL DEFAULT 0 CHECK("OutcomeUnknown" IN (0,1)),
  PRIMARY KEY ("RunId", "CallId")
);
CREATE TABLE "Checkpoints" (
  "RunId" TEXT PRIMARY KEY REFERENCES "Runs" ("Id"),
  "Label" TEXT NOT NULL,
  "Sequence" INTEGER NOT NULL,
  "Snapshot" TEXT NOT NULL
);
CREATE TABLE "Computers" (
  "Id" TEXT PRIMARY KEY,
  "PrincipalId" TEXT NOT NULL,
  "Name" TEXT NOT NULL,
  "Platform" TEXT NOT NULL CHECK ("Platform" IN ('Linux','Macos','Windows')),
  "SeenAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);
CREATE TABLE "ConfigDeletions" (
  "Kind" TEXT NOT NULL,
  "Id" TEXT NOT NULL,
  "Revision" INTEGER NOT NULL,
  "DeletedAtUnixMs" INTEGER NOT NULL,
  "Actor" TEXT,
  PRIMARY KEY("Kind", "Id", "Revision")
);
CREATE TABLE "Configs" (
  "Kind" TEXT NOT NULL,
  "Id" TEXT NOT NULL,
  "Revision" INTEGER NOT NULL CHECK ("Revision">0),
  "Body" TEXT NOT NULL,
  PRIMARY KEY ("Kind", "Id", "Revision")
);
CREATE TABLE "ContextCompactions" (
  "Ordinal" INTEGER PRIMARY KEY AUTOINCREMENT,
  "Id" TEXT NOT NULL UNIQUE,
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "RunId" TEXT NOT NULL REFERENCES "Runs" ("Id"),
  "ThroughOrdinal" INTEGER NOT NULL,
  "Body" TEXT NOT NULL
);
CREATE TABLE "Events" (
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "Sequence" INTEGER NOT NULL,
  "RunId" TEXT,
  "CallId" TEXT,
  "Kind" TEXT NOT NULL,
  "Payload" TEXT NOT NULL, "Actor" TEXT,
  PRIMARY KEY ("SessionId", "Sequence")
);
CREATE TABLE "ExecutionApprovals" (
  "Id" TEXT PRIMARY KEY,
  "OwnerKind" TEXT NOT NULL CHECK ("OwnerKind" IN ('Run','Agent','Workflow')),
  "SessionId" TEXT NOT NULL REFERENCES "Sessions"("Id"),
  "RunId" TEXT REFERENCES "Runs"("Id"),
  "AgentId" TEXT REFERENCES "Agents"("Id"),
  "ExecutionId" TEXT REFERENCES "AgentExecutions"("Id"),
  "Epoch" INTEGER CHECK ("Epoch" BETWEEN 1 AND 2147483647),
  "JobId" TEXT REFERENCES "Jobs"("Id"),
  "StepPath" TEXT,
  "Attempt" INTEGER CHECK ("Attempt" BETWEEN 1 AND 3),
  "CallId" TEXT NOT NULL,
  "Body" TEXT NOT NULL,
  "State" TEXT NOT NULL CHECK ("State" IN ('Pending','Approved','Denied','Expired')),
  "Consumed" INTEGER NOT NULL DEFAULT 0 CHECK ("Consumed" IN (0,1)),
  "Decider" TEXT,
  "Hook" TEXT,
  "AttentionKind" TEXT GENERATED ALWAYS AS (
    CASE "OwnerKind" WHEN 'Run' THEN 'Approval' WHEN 'Agent' THEN 'AgentApproval' WHEN 'Workflow' THEN 'WorkflowApproval' END
  ) VIRTUAL,
  CHECK (("RunId" IS NOT NULL) = ("OwnerKind" IN ('Run','Workflow'))),
  CHECK (("AgentId" IS NOT NULL) = ("OwnerKind"='Agent') AND ("ExecutionId" IS NOT NULL) = ("OwnerKind"='Agent') AND ("Epoch" IS NOT NULL) = ("OwnerKind"='Agent')),
  CHECK (("JobId" IS NOT NULL) = ("OwnerKind"='Workflow') AND ("StepPath" IS NOT NULL) = ("OwnerKind"='Workflow') AND ("Attempt" IS NOT NULL) = ("OwnerKind"='Workflow'))
);
CREATE TABLE "Folders" (
  "Id" TEXT PRIMARY KEY,
  "ComputerId" TEXT NOT NULL REFERENCES "Computers" ("Id") ON DELETE CASCADE,
  "Path" TEXT NOT NULL,
  -- The instructions and skills the computer reported last, a FolderContext.
  "Context" TEXT,
  "CreatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  UNIQUE ("ComputerId", "Path")
);
CREATE TABLE "GatewayAccountingOwners" (
    "CallId" TEXT NOT NULL REFERENCES "GatewayCalls"("Id") ON DELETE CASCADE,
    "AccountId" TEXT NOT NULL,
    PRIMARY KEY("CallId","AccountId")
);
CREATE TABLE "GatewayAttempts" (
  "Sequence" INTEGER PRIMARY KEY AUTOINCREMENT,
  "Id" TEXT NOT NULL UNIQUE,
  "CallId" TEXT NOT NULL REFERENCES "GatewayCalls" ("Id"),
  "Number" INTEGER NOT NULL CHECK ("Number" BETWEEN 1 AND 8),
  "State" TEXT NOT NULL CHECK ("State" IN ('Prepared','Dispatched','Streaming','Settled','Cancelled','Uncertain')),
  "InstanceId" TEXT NOT NULL,
  "Consumer" TEXT NOT NULL,
  "CreatedMs" INTEGER NOT NULL,
  "Admission" TEXT NOT NULL,
  "Body" TEXT NOT NULL,
  "BudgetAccount" TEXT,
  "BudgetSample" TEXT,
  "WorkflowJob" TEXT,
  "WorkflowStep" TEXT,
  "WorkflowSample" TEXT,
  "ModelConfirmed" INTEGER NOT NULL DEFAULT 0,
  "AccountingError" TEXT,
  UNIQUE ("CallId", "Number"),
  UNIQUE ("BudgetAccount", "BudgetSample"),
  UNIQUE ("WorkflowJob", "WorkflowStep", "WorkflowSample"),
  FOREIGN KEY ("BudgetAccount", "BudgetSample") REFERENCES "BudgetSamples" ("AccountId", "Id")
);
CREATE TABLE "GatewayCalls" (
  "Id" TEXT PRIMARY KEY,
  "Request" TEXT NOT NULL,
  "Body" TEXT NOT NULL,
  "Consumer" TEXT NOT NULL,
  "CreatedMs" INTEGER NOT NULL,
  "OwnerRun" TEXT GENERATED ALWAYS AS (CASE WHEN json_extract("Body",'$.Spec.Intent.Owner.Kind')='Run' THEN json_extract("Body",'$.Spec.Intent.Owner.RunId') END) VIRTUAL
, "AccountingPrincipal" TEXT);
CREATE TABLE "GatewayConfigHeads" (
  "Kind" TEXT NOT NULL,
  "Id" TEXT NOT NULL,
  "Revision" INTEGER NOT NULL,
  PRIMARY KEY ("Kind", "Id"),
  FOREIGN KEY ("Kind", "Id", "Revision") REFERENCES "GatewayConfigVersions" ("Kind", "Id", "Revision")
);
CREATE TABLE "GatewayConfigOperations" (
  "OperationId" TEXT PRIMARY KEY,
  "Request" TEXT NOT NULL,
  "Response" TEXT NOT NULL
);
CREATE TABLE "GatewayConfigVersions" (
  "Kind" TEXT NOT NULL CHECK ("Kind" IN ('Routes','Policies','Consumers','Quotas','InstancePolicies','Prices')),
  "Id" TEXT NOT NULL,
  "Revision" INTEGER NOT NULL CHECK ("Revision">0),
  "Body" TEXT NOT NULL,
  PRIMARY KEY ("Kind", "Id", "Revision")
);
CREATE TABLE "GatewayConsumers" (
  "Consumer" TEXT PRIMARY KEY,
  "ConfigId" TEXT NOT NULL UNIQUE
);
CREATE TABLE "GatewayCooldowns" (
  "Scope" TEXT PRIMARY KEY,
  "UntilMs" INTEGER NOT NULL
);
CREATE TABLE "GatewayFailures" (
  "AttemptId" TEXT PRIMARY KEY REFERENCES "GatewayAttempts" ("Id"),
  "Body" TEXT NOT NULL
);
CREATE TABLE "GatewayHealth" (
  "InstanceId" TEXT PRIMARY KEY,
  "Body" TEXT NOT NULL
);
CREATE TABLE "GatewayHealthOutcomes" (
  "AttemptId" TEXT PRIMARY KEY REFERENCES "GatewayAttempts" ("Id")
);
CREATE TABLE "GatewayInstances" (
  "InstanceId" TEXT PRIMARY KEY,
  "ConfigId" TEXT NOT NULL UNIQUE
);
CREATE TABLE "GatewayModelSelections" (
  "Id" TEXT PRIMARY KEY,
  "Request" TEXT NOT NULL,
  "Body" TEXT NOT NULL
);
CREATE TABLE "GatewayOperationCleanup" (
  "AttemptId" TEXT PRIMARY KEY REFERENCES "GatewayAttempts" ("Id"),
  "NextMs" INTEGER NOT NULL,
  "Failures" INTEGER NOT NULL CHECK ("Failures">=0),
  "LastCode" TEXT
);
CREATE TABLE "GatewayOperationContexts" (
  "AttemptId" TEXT PRIMARY KEY REFERENCES "GatewayAttempts" ("Id"),
  "SourceDigest" TEXT NOT NULL,
  "DeadlineMs" INTEGER NOT NULL CHECK ("DeadlineMs">=0)
);
CREATE TABLE "GatewayOperationFrames" (
  "AttemptId" TEXT NOT NULL REFERENCES "GatewayAttempts" ("Id"),
  "Ordinal" INTEGER NOT NULL CHECK ("Ordinal">=0),
  "Cursor" TEXT NOT NULL,
  "Body" TEXT NOT NULL,
  "Bytes" INTEGER NOT NULL CHECK ("Bytes">0),
  PRIMARY KEY ("AttemptId", "Ordinal"),
  UNIQUE ("AttemptId", "Cursor")
);
CREATE TABLE "GatewayOperationInitial" (
  "AttemptId" TEXT PRIMARY KEY REFERENCES "GatewayAttempts" ("Id"),
  "Body" TEXT NOT NULL
);
CREATE TABLE "GatewayOperationRequests" (
  "AttemptId" TEXT PRIMARY KEY REFERENCES "GatewayAttempts" ("Id"),
  "Body" TEXT NOT NULL
);
CREATE TABLE "GatewayRemoteOperations" (
  "AttemptId" TEXT PRIMARY KEY REFERENCES "GatewayAttempts" ("Id"),
  "Body" TEXT NOT NULL
);
CREATE TABLE "GatewayReservations" (
  "AttemptId" TEXT NOT NULL,
  "GroupId" TEXT NOT NULL,
  "Metric" TEXT NOT NULL,
  "Unit" TEXT NOT NULL,
  "Currency" TEXT NOT NULL,
  "Body" TEXT NOT NULL,
  "Reserved" TEXT NOT NULL,
  "Actual" TEXT,
  "Status" TEXT NOT NULL CHECK ("Status" IN ('Held','Known','Unknown')),
  PRIMARY KEY ("AttemptId", "GroupId", "Metric", "Unit", "Currency"),
  FOREIGN KEY ("AttemptId", "GroupId") REFERENCES "GatewayScopes" ("AttemptId", "GroupId")
);
CREATE TABLE "GatewayResponses" (
  "AttemptId" TEXT PRIMARY KEY REFERENCES "GatewayAttempts" ("Id"),
  "Body" TEXT NOT NULL
);
CREATE TABLE "GatewayRouteCounters" (
  "RouteKey" TEXT PRIMARY KEY,
  "NextOrdinal" INTEGER NOT NULL CHECK ("NextOrdinal">=0)
);
CREATE TABLE "GatewayRouteNames" (
  "Name" TEXT PRIMARY KEY,
  "RouteId" TEXT NOT NULL
);
CREATE TABLE "GatewayScopes" (
  "AttemptId" TEXT NOT NULL REFERENCES "GatewayAttempts" ("Id"),
  "GroupId" TEXT NOT NULL,
  PRIMARY KEY ("AttemptId", "GroupId")
);
CREATE TABLE "GatewaySettlements" (
  "OperationId" TEXT PRIMARY KEY,
  "AttemptId" TEXT NOT NULL REFERENCES "GatewayAttempts" ("Id"),
  "Request" TEXT NOT NULL,
  "Response" TEXT NOT NULL
);
CREATE TABLE "GatewayUsageFacts" (
  "AttemptId" TEXT NOT NULL REFERENCES "GatewayAttempts" ("Id"),
  "Metric" TEXT NOT NULL,
  "Unit" TEXT NOT NULL,
  "Currency" TEXT NOT NULL,
  "Quantity" TEXT,
  "Provenance" TEXT NOT NULL,
  "IncludedIn" TEXT,
  PRIMARY KEY ("AttemptId", "Metric", "Unit", "Currency")
);
CREATE TABLE "GatewayUsageObservations" (
  "AttemptId" TEXT PRIMARY KEY REFERENCES "GatewayAttempts" ("Id"),
  "Body" TEXT NOT NULL
);
CREATE TABLE "InputQueueBlocks" (
  "SessionId" TEXT PRIMARY KEY REFERENCES "Sessions" ("Id"),
  "Reason" TEXT NOT NULL
);
CREATE TABLE "JobBindings" (
    "JobId" TEXT PRIMARY KEY REFERENCES "Jobs"("Id") ON DELETE CASCADE,
    "Binding" TEXT NOT NULL
);
CREATE TABLE "JobExecutionPermits" (
    "JobId" TEXT PRIMARY KEY REFERENCES "Jobs"("Id") ON DELETE CASCADE,
    "ResourceGroup" TEXT,
    "Capacity" INTEGER,
    CHECK (("ResourceGroup" IS NULL AND "Capacity" IS NULL) OR
           ("ResourceGroup" IS NOT NULL AND "Capacity" IS NOT NULL AND "Capacity">0))
);
CREATE TABLE "JobInteractions" (
    "JobId" TEXT PRIMARY KEY REFERENCES "Jobs"("Id") ON DELETE CASCADE,
    "Sequence" INTEGER NOT NULL CHECK("Sequence" > 0),
    "Actor" TEXT NOT NULL,
    "Preview" TEXT NOT NULL,
    "Receipt" TEXT
, "DirectActor" TEXT);
CREATE TABLE JobNotifications (
  JobId TEXT PRIMARY KEY REFERENCES Jobs (Id) ON DELETE CASCADE,
  SessionId TEXT NOT NULL REFERENCES Sessions (Id),
  OwnerKind TEXT NOT NULL CHECK (OwnerKind IN ('Run','Agent')),
  OwnerId TEXT NOT NULL,
  Body TEXT NOT NULL,
  Consumed INTEGER NOT NULL DEFAULT 0 CHECK (Consumed IN (0,1))
);
CREATE TABLE "JobOutput" (
  "JobId" TEXT NOT NULL REFERENCES "Jobs" ("Id"),
  "Sequence" INTEGER NOT NULL,
  "Stream" TEXT NOT NULL CHECK ("Stream" IN ('Stdout','Stderr')),
  "Text" TEXT NOT NULL,
  PRIMARY KEY ("JobId", "Sequence")
);
CREATE TABLE "Jobs" (
  "Ordinal" INTEGER PRIMARY KEY AUTOINCREMENT,
  "Id" TEXT NOT NULL UNIQUE,
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "RunId" TEXT NOT NULL REFERENCES "Runs" ("Id"),
  "CallId" TEXT NOT NULL,
  "Kind" TEXT NOT NULL,
  "State" TEXT NOT NULL,
  "Preview" TEXT NOT NULL,
  "Outcome" TEXT,
  "Error" TEXT,
  "Note" TEXT,
  "CreatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  "UpdatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  "OutputCursor" INTEGER NOT NULL DEFAULT 0,
  "OutputBytes" INTEGER NOT NULL DEFAULT 0,
  "OutputTruncated" INTEGER NOT NULL DEFAULT 0,
  "CancelRequested" INTEGER NOT NULL DEFAULT 0, "Admission" TEXT, ExecutionClass TEXT NOT NULL DEFAULT 'Task'
    CHECK (ExecutionClass IN ('Task', 'Capability', 'Workflow')),
  UNIQUE ("RunId", "CallId"),
  FOREIGN KEY ("RunId", "CallId") REFERENCES "Calls" ("RunId", "CallId")
);
CREATE TABLE "MemoryBackfillReceipts" (
  "Authority" TEXT NOT NULL,
  "SpaceId" TEXT NOT NULL,
  "OperationId" TEXT NOT NULL,
  "RequestHash" TEXT NOT NULL,
  "Body" TEXT NOT NULL,
  PRIMARY KEY ("Authority", "SpaceId", "OperationId")
);
CREATE TABLE "MemoryCaptures" (
  "Sequence" INTEGER PRIMARY KEY AUTOINCREMENT,
  "Id" TEXT NOT NULL UNIQUE,
  "Authority" TEXT NOT NULL,
  "SpaceId" TEXT NOT NULL,
  "SourceId" TEXT NOT NULL,
  "WorkspaceId" TEXT NOT NULL,
  "Archive" TEXT NOT NULL,
  "Policy" TEXT NOT NULL,
  "Provenance" TEXT NOT NULL,
  "OriginSession" TEXT GENERATED ALWAYS AS (json_extract("Provenance",'$.SessionId')) STORED,
  "OriginRun" TEXT GENERATED ALWAYS AS (json_extract("Provenance",'$.RunId')) STORED,
  "OriginKind" TEXT GENERATED ALWAYS AS (json_extract("Provenance",'$.Kind')) STORED,
  "OriginRecord" TEXT GENERATED ALWAYS AS (json_extract("Provenance",'$.RecordId')) STORED,
  "OriginBlock" INTEGER GENERATED ALWAYS AS (COALESCE(json_extract("Provenance",'$.BlockIndex'), -1)) STORED,
  "MessageId" TEXT REFERENCES "Messages" ("Id"),
  "BlockIndex" INTEGER,
  "CallRunId" TEXT,
  "CallId" TEXT,
  "State" TEXT NOT NULL CHECK ("State" IN ('Pending','Running','Captured','Failed','Cancelled')),
  "Attempt" INTEGER NOT NULL DEFAULT 0,
  "LeaseEpoch" INTEGER NOT NULL DEFAULT 0,
  "LeaseUntil" INTEGER NOT NULL DEFAULT 0,
  "NextAttemptAt" INTEGER NOT NULL DEFAULT 0,
  "ErrorCode" TEXT,
  "Source" TEXT,
  "ScopedInput" TEXT,
  FOREIGN KEY ("CallRunId", "CallId") REFERENCES "Calls" ("RunId", "CallId"),
  UNIQUE ("Authority", "SpaceId", "SourceId"),
  CHECK (("MessageId" IS NOT NULL AND "BlockIndex" IS NOT NULL AND "CallId" IS NULL) OR ("MessageId" IS NULL AND "BlockIndex" IS NULL AND "CallId" IS NOT NULL AND "CallRunId" IS NOT NULL) OR "ScopedInput" IS NOT NULL OR "State" IN ('Captured','Cancelled'))
);
CREATE TABLE "MemoryDocuments" (
  "Namespace" TEXT NOT NULL,
  "Path" TEXT NOT NULL,
  "Revision" INTEGER NOT NULL CHECK ("Revision">0),
  "Bytes" INTEGER NOT NULL CHECK ("Bytes">=0),
  "Body" TEXT NOT NULL,
  PRIMARY KEY ("Namespace", "Path")
);
CREATE TABLE "MemoryFederationGrants" (
  "Id" TEXT PRIMARY KEY,
  "Authority" TEXT NOT NULL,
  "SpaceId" TEXT NOT NULL,
  "WorkspaceId" TEXT NOT NULL,
  "Archive" TEXT NOT NULL,
  "OperationId" TEXT NOT NULL,
  "RequestHash" TEXT NOT NULL,
  "Body" TEXT NOT NULL,
  "Kind" TEXT NOT NULL CHECK ("Kind" IN ('Export','Receive')),
  "Mode" TEXT NOT NULL CHECK ("Mode" IN ('Transient','Durable')),
  "State" TEXT NOT NULL CHECK ("State" IN ('Active','Ready','Revoked','Unavailable')),
  "Revision" INTEGER NOT NULL DEFAULT 1,
  "LatestSequence" INTEGER NOT NULL DEFAULT 0,
  "SessionId" TEXT REFERENCES "Sessions" ("Id"),
  "SubmissionKey" TEXT,
  "RunId" TEXT REFERENCES "Runs" ("Id"),
  UNIQUE ("Authority", "SpaceId", "WorkspaceId", "OperationId")
);
CREATE TABLE "MemoryFederationPackets" (
  "GrantId" TEXT NOT NULL REFERENCES "MemoryFederationGrants" ("Id"),
  "Sequence" INTEGER NOT NULL,
  "OperationId" TEXT,
  "PacketDigest" TEXT NOT NULL,
  "Body" TEXT NOT NULL,
  PRIMARY KEY ("GrantId", "Sequence"),
  UNIQUE ("GrantId", "OperationId")
);
CREATE TABLE "MemoryFederationSources" (
  "GrantId" TEXT NOT NULL REFERENCES "MemoryFederationGrants" ("Id"),
  "OriginId" TEXT NOT NULL,
  "Origin" TEXT NOT NULL,
  "RecordDigest" TEXT NOT NULL,
  "Authority" TEXT NOT NULL,
  "SpaceId" TEXT NOT NULL,
  "SourceId" TEXT NOT NULL,
  "Withdrawn" INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY ("GrantId", "OriginId"),
  UNIQUE ("Authority", "SpaceId", "SourceId")
);
CREATE TABLE "MemoryGenerationSources" (
  "GenerationId" TEXT NOT NULL REFERENCES "MemoryGenerations" ("Id"),
  "SourceId" TEXT NOT NULL,
  "Source" TEXT NOT NULL,
  "Prepared" INTEGER NOT NULL DEFAULT 0 CHECK ("Prepared" IN (0, 1)),
  PRIMARY KEY ("GenerationId", "SourceId")
);
CREATE TABLE "MemoryGenerations" (
  "Id" TEXT PRIMARY KEY,
  "Authority" TEXT NOT NULL,
  "SpaceId" TEXT NOT NULL,
  "WorkspaceId" TEXT NOT NULL,
  "Archive" TEXT NOT NULL,
  "Target" TEXT NOT NULL,
  "Embedding" TEXT,
  "Watermark" INTEGER NOT NULL,
  "OperationId" TEXT NOT NULL,
  "RequestHash" TEXT NOT NULL,
  "State" TEXT NOT NULL CHECK ("State" IN ('Pending','Running','Ready','Failed','Cancelled')),
  "Attempt" INTEGER NOT NULL DEFAULT 0,
  "LeaseEpoch" INTEGER NOT NULL DEFAULT 0,
  "LeaseUntil" INTEGER NOT NULL DEFAULT 0,
  "ErrorCode" TEXT,
  "Snapshot" TEXT, "Lineage" TEXT NOT NULL DEFAULT '',
  UNIQUE ("Authority", "SpaceId", "OperationId")
);
CREATE TABLE "MemoryIndexChunks" (
  "Lineage" TEXT NOT NULL REFERENCES "MemoryGenerations" ("Id"),
  "Id" TEXT NOT NULL,
  "SourceId" TEXT NOT NULL,
  "Source" TEXT NOT NULL,
  "Body" TEXT NOT NULL,
  "Bytes" INTEGER NOT NULL,
  "RowDigest" TEXT,
  "Written" INTEGER NOT NULL DEFAULT 0 CHECK ("Written" IN (0, 1)),
  PRIMARY KEY ("Lineage", "Id")
);
CREATE TABLE "MemoryIndexRetirements" (
  "GenerationId" TEXT PRIMARY KEY REFERENCES "MemoryGenerations" ("Id"),
  "State" TEXT NOT NULL CHECK ("State" IN ('Pending','Running','Removed','Failed')),
  "Attempt" INTEGER NOT NULL DEFAULT 0,
  "LeaseEpoch" INTEGER NOT NULL DEFAULT 0,
  "LeaseUntil" INTEGER NOT NULL DEFAULT 0,
  "ErrorCode" TEXT
);
CREATE TABLE "MemoryIndexSpaces" (
  "Authority" TEXT NOT NULL,
  "SpaceId" TEXT NOT NULL,
  "Desired" TEXT NOT NULL REFERENCES "MemoryGenerations" ("Id"),
  "Published" TEXT REFERENCES "MemoryGenerations" ("Id"),
  PRIMARY KEY ("Authority", "SpaceId")
);
CREATE TABLE "MemoryPrivateBindings" (
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "OwnerKey" TEXT NOT NULL,
  "RunId" TEXT NOT NULL,
  "Kind" TEXT NOT NULL,
  "OwnerId" TEXT NOT NULL,
  "OwnerPath" TEXT NOT NULL,
  "Snapshot" TEXT NOT NULL,
  "MemoryDigest" TEXT NOT NULL,
  PRIMARY KEY ("SessionId", "OwnerKey"),
  UNIQUE ("Kind", "OwnerId", "OwnerPath")
);
CREATE TABLE "MemoryPrivateContexts" (
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "OwnerKey" TEXT NOT NULL,
  "Body" TEXT NOT NULL,
  PRIMARY KEY ("SessionId", "OwnerKey")
);
CREATE TABLE "MemoryQueries" (
  "Id" TEXT PRIMARY KEY,
  "Authority" TEXT NOT NULL,
  "SpaceId" TEXT NOT NULL,
  "WorkspaceId" TEXT NOT NULL,
  "Archive" TEXT NOT NULL,
  "Request" TEXT NOT NULL,
  "OperationId" TEXT NOT NULL,
  "RequestHash" TEXT NOT NULL,
  "GenerationId" TEXT NOT NULL REFERENCES "MemoryGenerations" ("Id"),
  "Generation" TEXT NOT NULL,
  "Reranker" TEXT,
  "SourceWatermark" INTEGER NOT NULL,
  "State" TEXT NOT NULL CHECK ("State" IN ('Pending','Running','Ready','Failed','Cancelled')),
  "Attempt" INTEGER NOT NULL DEFAULT 0,
  "LeaseEpoch" INTEGER NOT NULL DEFAULT 0,
  "LeaseUntil" INTEGER NOT NULL DEFAULT 0,
  "InFlight" TEXT,
  "ErrorCode" TEXT,
  "Receipt" TEXT,
  UNIQUE ("Authority", "SpaceId", "OperationId")
);
CREATE TABLE "MemoryQueryCheckpoints" (
  "QueryId" TEXT NOT NULL REFERENCES "MemoryQueries" ("Id"),
  "Stage" TEXT NOT NULL CHECK ("Stage" IN ('Vector','Candidates','Ranked')),
  "Body" TEXT NOT NULL,
  PRIMARY KEY ("QueryId", "Stage")
);
CREATE TABLE "MemoryReceipts" (
  "RunId" TEXT NOT NULL REFERENCES "Runs" ("Id"),
  "CallId" TEXT NOT NULL,
  "RequestHash" TEXT NOT NULL,
  "Body" TEXT NOT NULL,
  PRIMARY KEY ("RunId", "CallId"),
  FOREIGN KEY ("RunId", "CallId") REFERENCES "Calls" ("RunId", "CallId")
);
CREATE TABLE "MemorySigningIdentity" (
  "Singleton" INTEGER PRIMARY KEY CHECK ("Singleton"=1),
  "Authority" TEXT NOT NULL,
  "Key" BLOB NOT NULL
);
CREATE TABLE "MemorySourceChanges" (
  "Sequence" INTEGER PRIMARY KEY AUTOINCREMENT,
  "Authority" TEXT NOT NULL,
  "SpaceId" TEXT NOT NULL,
  "SourceId" TEXT NOT NULL,
  "Revision" INTEGER NOT NULL,
  FOREIGN KEY ("Authority", "SpaceId", "SourceId", "Revision") REFERENCES "MemorySourceVersions" ("Authority", "SpaceId", "SourceId", "Revision")
);
CREATE TABLE "MemorySourceHeads" (
  "Authority" TEXT NOT NULL,
  "SpaceId" TEXT NOT NULL,
  "SourceId" TEXT NOT NULL,
  "Revision" INTEGER NOT NULL CHECK ("Revision">0),
  "Epoch" INTEGER NOT NULL CHECK ("Epoch">0),
  "Deleted" INTEGER NOT NULL CHECK ("Deleted" IN (0, 1)),
  PRIMARY KEY ("Authority", "SpaceId", "SourceId")
);
CREATE TABLE "MemorySourceReceipts" (
  "Authority" TEXT NOT NULL,
  "SpaceId" TEXT NOT NULL,
  "OperationId" TEXT NOT NULL,
  "RequestHash" TEXT NOT NULL,
  "SourceId" TEXT NOT NULL,
  "Revision" INTEGER NOT NULL,
  PRIMARY KEY ("Authority", "SpaceId", "OperationId"),
  FOREIGN KEY ("Authority", "SpaceId", "SourceId", "Revision") REFERENCES "MemorySourceVersions" ("Authority", "SpaceId", "SourceId", "Revision")
);
CREATE TABLE "MemorySourceVersions" (
  "Authority" TEXT NOT NULL,
  "SpaceId" TEXT NOT NULL,
  "SourceId" TEXT NOT NULL,
  "Revision" INTEGER NOT NULL CHECK ("Revision">0),
  "Bytes" INTEGER NOT NULL CHECK ("Bytes">=0),
  "Body" TEXT NOT NULL,
  "Content" TEXT,
  PRIMARY KEY ("Authority", "SpaceId", "SourceId", "Revision"),
  FOREIGN KEY ("Authority", "SpaceId", "SourceId") REFERENCES "MemorySourceHeads" ("Authority", "SpaceId", "SourceId")
);
CREATE TABLE "Messages" (
  "Ordinal" INTEGER PRIMARY KEY AUTOINCREMENT,
  "Id" TEXT NOT NULL UNIQUE,
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "RunId" TEXT NOT NULL REFERENCES "Runs" ("Id"),
  "Body" TEXT NOT NULL
);
CREATE TABLE "ModelCallEvents" (
  "CallId" TEXT NOT NULL REFERENCES "ModelCalls" ("Id"),
  "Sequence" INTEGER NOT NULL CHECK ("Sequence">0),
  "Kind" TEXT NOT NULL,
  "Payload" TEXT NOT NULL,
  "CreatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  PRIMARY KEY ("CallId", "Sequence")
);
CREATE TABLE "ModelCalls" (
  "Id" TEXT PRIMARY KEY,
  "PrincipalId" TEXT NOT NULL,
  "IdemKey" TEXT NOT NULL,
  "RequestHash" TEXT NOT NULL,
  "Model" TEXT NOT NULL,
  "Request" TEXT NOT NULL,
  "Status" TEXT NOT NULL CHECK ("Status" IN ('Queued','Running','Completed','Failed','Cancelled','Unknown')),
  "Target" TEXT NOT NULL,
  "AfterCallId" TEXT REFERENCES "ModelCalls" ("Id"),
  "Output" TEXT,
  "Reply" TEXT,
  "StopReason" TEXT,
  "Usage" TEXT,
  "Cost" TEXT,
  "Error" TEXT,
  "CreatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  "UpdatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')), "Authority" TEXT, "AdmittedAccess" TEXT,
  UNIQUE ("PrincipalId", "IdemKey")
);
CREATE TABLE "ModelCandidateRunAnchors" (
  "AttemptId" TEXT PRIMARY KEY REFERENCES "ModelCandidateSelections" ("AttemptId"),
  "RunId" TEXT NOT NULL REFERENCES "Runs" ("Id"),
  "SourceDigest" TEXT NOT NULL
);
CREATE TABLE "ModelCandidateSelections" (
  "AttemptId" TEXT PRIMARY KEY REFERENCES "GatewayResponses" ("AttemptId"),
  "Body" TEXT NOT NULL
);
CREATE TABLE "ModelSelectorSamples" (
  "Id" TEXT PRIMARY KEY,
  "Owner" TEXT NOT NULL,
  "ParentId" TEXT NOT NULL,
  "AccountId" TEXT REFERENCES "AgentBudgetAccounts" ("Id"),
  "WorkflowJob" TEXT REFERENCES "Jobs" ("Id"),
  "WorkflowStep" TEXT,
  "ReservedTokens" INTEGER NOT NULL CHECK ("ReservedTokens">0),
  "OutputTokens" INTEGER CHECK ("OutputTokens">=0 AND "OutputTokens"<="ReservedTokens"),
  "Released" INTEGER NOT NULL DEFAULT 0 CHECK ("Released" IN (0, 1)),
  "Body" TEXT NOT NULL,
  "CandidateAttempt" TEXT REFERENCES "GatewayAttempts" ("Id"),
  "CandidateDigest" TEXT,
  "SelectorAttempt" TEXT REFERENCES "GatewayAttempts" ("Id") DEFERRABLE INITIALLY DEFERRED,
  "SelectionError" TEXT,
  UNIQUE ("Owner", "ParentId"),
  CHECK (("AccountId" IS NOT NULL AND "WorkflowJob" IS NULL AND "WorkflowStep" IS NULL) OR ("AccountId" IS NULL AND "WorkflowJob" IS NOT NULL AND "WorkflowStep" IS NOT NULL))
);
CREATE TABLE "PermissionRules" (
  "Id" TEXT PRIMARY KEY,
  "WorkspaceId" TEXT NOT NULL,
  "SessionId" TEXT REFERENCES "Sessions" ("Id"),
  "Rule" TEXT NOT NULL,
  "CreatedBy" TEXT NOT NULL,
  "CreatedAt" INTEGER NOT NULL
);
CREATE TABLE "PrincipalKeys" (
  "KeyId" TEXT PRIMARY KEY,
  "PrincipalId" TEXT NOT NULL REFERENCES "Principals" ("Id"),
  "Name" TEXT NOT NULL,
  "Verifier" TEXT NOT NULL,
  "Access" TEXT NOT NULL,
  "CreatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  "CreatedBy" TEXT,
  "ExpiresAt" TEXT CHECK ("ExpiresAt" IS NULL OR julianday("ExpiresAt") IS NOT NULL),
  "RevokedAt" TEXT,
  "LastUsedAt" TEXT
);
CREATE TABLE "Principals" (
  "Id" TEXT PRIMARY KEY,
  "Name" TEXT NOT NULL,
  "Status" TEXT NOT NULL CHECK ("Status" IN ('Active','Disabled')),
  "Access" TEXT NOT NULL,
  "CreatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  "CreatedBy" TEXT,
  "DisabledAt" TEXT
);
CREATE TABLE "RecipeLegacyBranches" (
  "Family" TEXT NOT NULL,
  "Revision" INTEGER NOT NULL,
  "Member" TEXT NOT NULL REFERENCES "RecipeMembers"("Id"),
  PRIMARY KEY("Family", "Revision")
);
CREATE TABLE "RecipeMembers" (
  "Id" TEXT PRIMARY KEY,
  "Family" TEXT NOT NULL,
  "Active" INTEGER NOT NULL CHECK("Active" IN (0,1))
);
CREATE TABLE "RemoteExecutions" (
    "Id" TEXT PRIMARY KEY,
    "PrincipalId" TEXT NOT NULL,
    "RequestDigest" TEXT NOT NULL,
    "Body" TEXT NOT NULL
);
CREATE TABLE "ResearchAccounts" (
  "AccountId" TEXT PRIMARY KEY REFERENCES "AgentBudgetAccounts" ("Id"),
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "RequestLimit" INTEGER NOT NULL CHECK ("RequestLimit">0),
  "ByteLimit" INTEGER NOT NULL CHECK ("ByteLimit">0),
  "Requests" INTEGER NOT NULL DEFAULT 0 CHECK ("Requests">=0 AND "Requests"<="RequestLimit"),
  "UsedBytes" INTEGER NOT NULL DEFAULT 0 CHECK ("UsedBytes">=0),
  "ReservedBytes" INTEGER NOT NULL DEFAULT 0 CHECK ("ReservedBytes">=0),
  CHECK ("UsedBytes"+"ReservedBytes"<="ByteLimit")
);
CREATE TABLE "ResearchRequests" (
  "Id" TEXT PRIMARY KEY,
  "AccountId" TEXT NOT NULL REFERENCES "ResearchAccounts" ("AccountId"),
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "Owner" TEXT NOT NULL,
  "CallId" TEXT NOT NULL,
  "Request" TEXT NOT NULL,
  "Reservation" TEXT NOT NULL,
  "Fence" TEXT NOT NULL,
  "State" TEXT NOT NULL CHECK ("State" IN ('Reserved','Dispatched','Settled','Released')),
  "ReservedBytes" INTEGER NOT NULL CHECK ("ReservedBytes">0),
  "UsedBytes" INTEGER CHECK ("UsedBytes">=0 AND "UsedBytes"<="ReservedBytes"),
  "Result" TEXT,
  UNIQUE ("Owner", "CallId"),
  CHECK (("State"='Settled')=("Result" IS NOT NULL)),
  CHECK (("State"='Settled')=("UsedBytes" IS NOT NULL))
);
CREATE TABLE "RunApprovalTurns" (
  "RunId" TEXT PRIMARY KEY REFERENCES "Runs"("Id"),
  "CallId" TEXT NOT NULL,
  "Calls" TEXT NOT NULL,
  "Snapshot" TEXT NOT NULL,
  "NeedsWorker" INTEGER NOT NULL DEFAULT 0 CHECK("NeedsWorker" IN (0,1))
);
CREATE TABLE "RunBudgetLinks" (
  "RunId" TEXT PRIMARY KEY REFERENCES "Runs" ("Id"),
  "AccountId" TEXT NOT NULL REFERENCES "AgentBudgetAccounts" ("Id")
);
CREATE TABLE "RunCancelIntents" (
  "RunId" TEXT PRIMARY KEY REFERENCES "Runs" ("Id")
);
CREATE TABLE "RunCandidateRecoveries" (
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "OperationId" TEXT NOT NULL,
  "RequestHash" TEXT NOT NULL,
  "Body" TEXT NOT NULL,
  PRIMARY KEY ("SessionId", "OperationId")
);
CREATE TABLE "Runs" (
  "Id" TEXT PRIMARY KEY,
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "State" TEXT NOT NULL,
  "Request" TEXT NOT NULL,
  "Snapshot" TEXT NOT NULL,
  "Error" TEXT,
  "IdemKey" TEXT NOT NULL,
  "RequestHash" TEXT NOT NULL,
  "CreatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')), "Settings" TEXT, "Actor" TEXT, "Authority" TEXT, "AdmittedAccess" TEXT,
  UNIQUE ("SessionId", "IdemKey")
);
CREATE TABLE "SessionApprovalModes" (
  "SessionId" TEXT PRIMARY KEY REFERENCES "Sessions" ("Id"),
  "Mode" TEXT NOT NULL,
  "SetBy" TEXT NOT NULL,
  "SetAt" INTEGER NOT NULL
);
CREATE TABLE "SessionCronFires" (
  "Ordinal" INTEGER PRIMARY KEY AUTOINCREMENT,
  "Id" TEXT NOT NULL UNIQUE,
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "TaskId" TEXT NOT NULL REFERENCES "SessionCrons" ("Id"),
  "NominalMs" INTEGER NOT NULL,
  "AcceptedMs" INTEGER NOT NULL,
  "InputId" TEXT NOT NULL UNIQUE REFERENCES "SessionInputs" ("Id"),
  UNIQUE ("TaskId", "NominalMs")
);
CREATE TABLE "SessionCrons" (
  "Ordinal" INTEGER PRIMARY KEY AUTOINCREMENT,
  "Id" TEXT NOT NULL UNIQUE,
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "IdemKey" TEXT NOT NULL,
  "Request" TEXT NOT NULL,
  "State" TEXT NOT NULL CHECK ("State" IN ('Scheduled','Missed','Completed','Deleted','Expired','Stopped','Blocked')),
  "Recurring" INTEGER NOT NULL,
  "Durable" INTEGER NOT NULL,
  "Fold" TEXT NOT NULL,
  "ExpiresMs" INTEGER NOT NULL,
  "CreatedMs" INTEGER NOT NULL,
  "NextMs" INTEGER,
  "LastFiredMs" INTEGER,
  "LastInputId" TEXT REFERENCES "SessionInputs" ("Id"),
  "Decision" TEXT CHECK ("Decision" IN ('Run','Skip')),
  "Error" TEXT,
  "TzdbVersion" TEXT NOT NULL, "Authority" TEXT, "AdmittedAccess" TEXT,
  UNIQUE ("SessionId", "IdemKey")
);
CREATE TABLE "SessionInputs" (
  "Ordinal" INTEGER PRIMARY KEY AUTOINCREMENT,
  "Id" TEXT NOT NULL UNIQUE,
  "SessionId" TEXT NOT NULL REFERENCES "Sessions" ("Id"),
  "IdemKey" TEXT NOT NULL,
  "Request" TEXT NOT NULL,
  "State" TEXT NOT NULL CHECK ("State" IN ('Pending','Consumed','Withdrawn')),
  "CreatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  "RunId" TEXT REFERENCES "Runs" ("Id"),
  "MessageId" TEXT REFERENCES "Messages" ("Id"),
  "Source" TEXT, "Actor" TEXT, "Authority" TEXT, "AdmittedAccess" TEXT,
  UNIQUE ("SessionId", "IdemKey")
);
CREATE TABLE "SessionSettings" (
  "SessionId" TEXT PRIMARY KEY REFERENCES "Sessions" ("Id"),
  "Revision" INTEGER NOT NULL,
  "Body" TEXT NOT NULL
);
CREATE TABLE "Sessions" (
  "Id" TEXT PRIMARY KEY,
  "State" TEXT NOT NULL,
  "WorkspaceId" TEXT NOT NULL,
  "Snapshot" TEXT NOT NULL,
  "CreatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  "Seq" INTEGER NOT NULL DEFAULT 0,
  "RetainedAfter" INTEGER NOT NULL DEFAULT 0
, "Lifetime" TEXT NOT NULL DEFAULT 'Persistent' CHECK ("Lifetime" IN ('Persistent','Run')), "Model" TEXT, "Controls" TEXT, "PrincipalId" TEXT, "WorktreeId" TEXT REFERENCES "Worktrees" ("Id"), "Archived" INTEGER NOT NULL DEFAULT 0 CHECK ("Archived" IN (0,1)), "Anonymous" INTEGER NOT NULL DEFAULT 0 CHECK ("Anonymous" IN (0,1)), "Name" TEXT, "Tags" TEXT);
CREATE TABLE "SummaryPrograms" (
  "Id" TEXT PRIMARY KEY,
  "RunId" TEXT NOT NULL REFERENCES "Runs" ("Id"),
  "State" TEXT NOT NULL CHECK ("State" IN ('Active','Committed','Closed')),
  "Body" TEXT NOT NULL
);
CREATE TABLE "TaskMemos" (
  "WorkspaceId" TEXT PRIMARY KEY,
  "Revision" INTEGER NOT NULL,
  "Body" TEXT NOT NULL
);
CREATE TABLE "TriggerDefinitions" (
  "TriggerId" TEXT NOT NULL REFERENCES "Triggers" ("Id"),
  "Revision" INTEGER NOT NULL,
  "Body" TEXT NOT NULL,
  "DependencyDigest" TEXT NOT NULL,
  "TzdbVersion" TEXT NOT NULL, "Publisher" TEXT,
  PRIMARY KEY ("TriggerId", "Revision")
);
CREATE TABLE "TriggerFires" (
  "Ordinal" INTEGER PRIMARY KEY AUTOINCREMENT,
  "Id" TEXT NOT NULL UNIQUE,
  "TriggerId" TEXT NOT NULL,
  "Revision" INTEGER NOT NULL,
  "OccurrenceKey" TEXT NOT NULL,
  "RequestHash" TEXT NOT NULL,
  "Payload" TEXT NOT NULL,
  "State" TEXT NOT NULL CHECK ("State" IN ('Pending','Missed','Submitted','Skipped','Failed')),
  "NominalMs" INTEGER NOT NULL,
  "SessionKey" TEXT NOT NULL UNIQUE,
  "SessionId" TEXT REFERENCES "Sessions" ("Id"),
  "RunId" TEXT REFERENCES "Runs" ("Id"),
  "Error" TEXT,
  "CreatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  "UpdatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  FOREIGN KEY ("TriggerId", "Revision") REFERENCES "TriggerDefinitions" ("TriggerId", "Revision"),
  UNIQUE ("TriggerId", "OccurrenceKey")
);
CREATE TABLE "Triggers" (
  "Id" TEXT PRIMARY KEY,
  "Revision" INTEGER NOT NULL,
  "Version" INTEGER NOT NULL,
  "State" TEXT NOT NULL CHECK ("State" IN ('Enabled','Paused','Deleted')),
  "NextNominalMs" INTEGER,
  "NextDueMs" INTEGER,
  "Error" TEXT,
  "CreatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  "UpdatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
, "PrincipalId" TEXT);
CREATE TABLE "WorkflowActivities" (
  "Sequence" INTEGER PRIMARY KEY AUTOINCREMENT,
  "JobId" TEXT NOT NULL REFERENCES "Jobs" ("Id"),
  "StepPath" TEXT NOT NULL,
  "Id" TEXT NOT NULL,
  "Kind" TEXT NOT NULL CHECK ("Kind" IN ('Model','Tool')),
  "State" TEXT NOT NULL CHECK ("State" IN ('Running','Completed','Interrupted')),
  "Attempt" INTEGER NOT NULL CHECK ("Attempt" BETWEEN 1 AND 3),
  "Request" TEXT NOT NULL,
  "Result" TEXT,
  "ReservedTokens" INTEGER NOT NULL DEFAULT 0 CHECK ("ReservedTokens">=0),
  "OutputTokens" INTEGER CHECK ("OutputTokens">=0),
  "StartedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  "UpdatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  "SideEffect" TEXT NOT NULL DEFAULT 'None' CHECK ("SideEffect" IN ('None','Idempotent','Reconcile')),
  "Preview" TEXT,
  "Dispatched" INTEGER NOT NULL DEFAULT 0 CHECK ("Dispatched" IN (0, 1)),
  "ApprovalId" TEXT,
  "ReconciliationNote" TEXT,
  "ModelDeadlineMs" INTEGER CHECK ("ModelDeadlineMs" IS NULL OR "ModelDeadlineMs">=0),
  "Capture" INTEGER CHECK ("Capture" IN (0, 1)),
  CHECK (("Kind"='Tool')=("Capture" IS NOT NULL)),
  UNIQUE ("JobId", "StepPath", "Kind", "Id")
);
CREATE TABLE "WorkflowBudgets" (
  "JobId" TEXT PRIMARY KEY REFERENCES "Jobs"("Id"),
  "MaxTurns" INTEGER NOT NULL CHECK("MaxTurns" > 0),
  "MaxOutputTokens" INTEGER NOT NULL CHECK("MaxOutputTokens" > 0)
);
CREATE TABLE "WorkflowIterations" (
  "JobId" TEXT NOT NULL REFERENCES "Jobs"("Id"),
  "LoopPath" TEXT NOT NULL,
  "Iteration" INTEGER NOT NULL CHECK("Iteration" >= 0),
  "State" TEXT NOT NULL CHECK("State" IN ('Running', 'Completed')),
  "Input" TEXT NOT NULL,
  "InputDigest" TEXT NOT NULL,
  "Output" TEXT,
  "StateDigest" TEXT,
  "UpdatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  PRIMARY KEY("JobId", "LoopPath", "Iteration")
);
CREATE TABLE "WorkflowMessages" (
  "Ordinal" INTEGER PRIMARY KEY AUTOINCREMENT,
  "JobId" TEXT NOT NULL REFERENCES "Jobs" ("Id"),
  "StepPath" TEXT NOT NULL,
  "Id" TEXT NOT NULL,
  "Body" TEXT NOT NULL,
  UNIQUE ("JobId", "StepPath", "Id")
);
CREATE TABLE "WorkflowSteps" (
  "JobId" TEXT NOT NULL REFERENCES "Jobs" ("Id"),
  "NodeId" TEXT NOT NULL,
  "StepPath" TEXT NOT NULL,
  "Attempt" INTEGER NOT NULL CHECK ("Attempt" BETWEEN 1 AND 3),
  "State" TEXT NOT NULL CHECK ("State" IN ('Running','Completed','Skipped','Failed','Interrupted','Waiting')),
  "Input" TEXT NOT NULL,
  "Output" TEXT,
  "Error" TEXT,
  "StartedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  "UpdatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')), "Retry" TEXT,
  PRIMARY KEY ("JobId", "StepPath", "Attempt")
);
CREATE TABLE "WorkflowWaits" (
  "JobId" TEXT NOT NULL REFERENCES "Jobs" ("Id"),
  "StepPath" TEXT NOT NULL,
  "Kind" TEXT NOT NULL CHECK ("Kind" IN ('Timer','Signal','Retry','Approval')),
  "State" TEXT NOT NULL CHECK ("State" IN ('Waiting','Ready','Completed','Cancelled','Expired')),
  "Config" TEXT NOT NULL,
  "Input" TEXT NOT NULL,
  "CreatedMs" INTEGER NOT NULL,
  "DeadlineMs" INTEGER NOT NULL,
  "WakeMs" INTEGER,
  "Signal" TEXT,
  "IdempotencyKey" TEXT,
  "Payload" TEXT,
  PRIMARY KEY ("JobId", "StepPath")
);
CREATE TABLE "Worktrees" (
  "Id" TEXT PRIMARY KEY,
  "WorkspaceId" TEXT NOT NULL,
  "Name" TEXT NOT NULL,
  "Path" TEXT NOT NULL,
  "Branch" TEXT NOT NULL,
  "BaseCommit" TEXT NOT NULL,
  -- The base repository's git directory, as it was at creation.
  "GitDir" TEXT NOT NULL,
  "GitDevice" INTEGER NOT NULL,
  "GitInode" INTEGER NOT NULL,
  -- The worktree's administrative directory inside gitDir, once added.
  "AdminDir" TEXT,
  -- The worktree directory's identity, once added.
  "Device" INTEGER,
  "Inode" INTEGER,
  "State" TEXT NOT NULL CHECK ("State" IN ('Creating','Ready','Removing','Removed','Failed')),
  "Error" TEXT,
  "CreatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  "UpdatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  CHECK ("State" IN ('Creating','Failed','Removed') OR ("AdminDir" IS NOT NULL AND "Device" IS NOT NULL AND "Inode" IS NOT NULL))
);
CREATE UNIQUE INDEX OneActiveRun ON Runs (SessionId) WHERE State IN ('Queued','Running','AwaitingPermission','ReconcileRequired');
CREATE INDEX EventSessionKind ON Events (SessionId, Kind, Sequence);
CREATE INDEX MessageSession ON Messages (SessionId, Ordinal);
CREATE INDEX MessageRun ON Messages (RunId, Ordinal);
CREATE INDEX SessionJobs ON Jobs (SessionId, Ordinal);
CREATE INDEX TriggerDue ON Triggers (State, NextDueMs);
CREATE INDEX TriggerPending ON TriggerFires (State, Ordinal);
CREATE INDEX PendingSessionInputs ON SessionInputs (SessionId, Ordinal) WHERE State='Pending';
CREATE INDEX InputCronPending ON SessionInputs (SessionId, json_extract(Source,'$.TaskId'), State);
CREATE INDEX SessionCronDue ON SessionCrons (State, NextMs);
CREATE INDEX ContextCompactionsSession ON ContextCompactions (SessionId, Ordinal);
CREATE INDEX AutomaticCompactionRun ON AutomaticCompactionAttempts (RunId, Ordinal);
CREATE INDEX AutomaticCompactionSession ON AutomaticCompactionAttempts (SessionId, Ordinal);
CREATE UNIQUE INDEX OneActiveAgentExecution ON AgentExecutions (AgentId) WHERE State IN ('Queued','Running','WaitingApproval','Paused','Interrupted','ReconcileRequired');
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
CREATE UNIQUE INDEX GatewayRemoteIdentity ON GatewayRemoteOperations (json_extract(Body,'$.Operation.Origin.Driver'), json_extract(Body,'$.Operation.Origin.Instance.Id'), json_extract(Body,'$.Operation.Origin.Instance.Revision'), json_extract(Body,'$.Operation.RemoteId'));
CREATE UNIQUE INDEX SummaryProgramActive ON SummaryPrograms (RunId) WHERE State='Active';
CREATE INDEX ModelCallsByPrincipal ON ModelCalls (PrincipalId, CreatedAt, Id);
CREATE INDEX PrincipalKeysByPrincipal ON PrincipalKeys (PrincipalId, CreatedAt);
CREATE INDEX AttentionItemsBySession ON AttentionItems (SessionId, Kind);
CREATE VIEW AttentionSessions AS
SELECT Id AS SessionId, State AS SessionState, WorkspaceId,
       json_extract(Snapshot, '$.Recipe.Id') AS RecipeId,
       json_extract(Snapshot, '$.Recipe.Revision') AS RecipeRevision
FROM Sessions;
CREATE VIEW AttentionDesired AS
-- Approvals of a Run that still runs.
SELECT 'Approval' AS SourceKind, a.Id AS SourceId, 'Approval' AS Kind, 'Approval.Pending' AS Reason,
       json_object('Kind', 'Approval', 'SessionId', a.SessionId, 'ApprovalId', a.Id, 'RunId', a.RunId) AS Subject,
       a.SessionId, s.WorkspaceId, s.RecipeId, s.RecipeRevision, NULL AS TriggerId
FROM Approvals a JOIN AttentionSessions s ON s.SessionId = a.SessionId JOIN Runs r ON r.Id = a.RunId
WHERE a.State = 'Pending' AND r.State IN ('Queued','Running','AwaitingPermission')
UNION ALL
-- Approvals of a sub-agent execution that has not ended.
SELECT 'AgentApproval', a.Id, 'Approval', 'AgentApproval.Pending',
       json_object('Kind', 'Approval', 'SessionId', a.SessionId, 'ApprovalId', a.Id, 'AgentId', a.AgentId, 'ExecutionId', a.ExecutionId),
       a.SessionId, s.WorkspaceId, s.RecipeId, s.RecipeRevision, NULL
FROM AgentApprovals a JOIN AttentionSessions s ON s.SessionId = a.SessionId JOIN AgentExecutions e ON e.Id = a.ExecutionId
WHERE a.State = 'Pending' AND a.Consumed = 0 AND e.State IN ('Queued','Running','WaitingApproval','Paused')
UNION ALL
-- Approvals of a workflow effect whose Run still runs.
SELECT 'WorkflowApproval', a.Id, 'Approval', 'WorkflowApproval.Pending',
       json_object('Kind', 'Approval', 'SessionId', a.SessionId, 'ApprovalId', a.Id, 'RunId', a.RunId, 'JobId', a.JobId),
       a.SessionId, s.WorkspaceId, s.RecipeId, s.RecipeRevision, NULL
FROM WorkflowApprovals a JOIN AttentionSessions s ON s.SessionId = a.SessionId JOIN Runs r ON r.Id = a.RunId
WHERE a.State = 'Pending' AND a.Consumed = 0 AND r.State IN ('Queued','Running','AwaitingPermission')
UNION ALL
-- A trigger occurrence that missed its window waits for a run or skip decision.
SELECT 'TriggerFire', f.Id, 'Decision', 'TriggerFire.Missed',
       CASE WHEN f.SessionId IS NULL
            THEN json_object('Kind', 'TriggerFire', 'TriggerId', f.TriggerId, 'FireId', f.Id)
            ELSE json_object('Kind', 'TriggerFire', 'TriggerId', f.TriggerId, 'FireId', f.Id, 'SessionId', f.SessionId) END,
       f.SessionId, json_extract(d.Body, '$.WorkspaceId'), json_extract(d.Body, '$.Recipe.Id'),
       json_extract(d.Body, '$.Recipe.Revision'), f.TriggerId
FROM TriggerFires f JOIN TriggerDefinitions d ON d.TriggerId = f.TriggerId AND d.Revision = f.Revision
WHERE f.State = 'Missed'
UNION ALL
-- A missed one-shot Session cron waits for a run or skip decision.
SELECT 'SessionCron', c.Id, 'Decision', 'SessionCron.Missed',
       json_object('Kind', 'SessionCron', 'SessionId', c.SessionId, 'CronId', c.Id),
       c.SessionId, s.WorkspaceId, s.RecipeId, s.RecipeRevision, NULL
FROM SessionCrons c JOIN AttentionSessions s ON s.SessionId = c.SessionId
WHERE c.State = 'Missed' AND c.Decision IS NULL
UNION ALL
-- Model candidates of a running Run that wait for a manual choice.
SELECT 'ModelSelection', m.AttemptId, 'Decision', 'ModelSelection.Pending',
       json_object('Kind', 'ModelSelection', 'SessionId', r.SessionId, 'AttemptId', m.AttemptId, 'RunId', r.Id),
       r.SessionId, s.WorkspaceId, s.RecipeId, s.RecipeRevision, NULL
FROM ModelCandidateSelections m JOIN ModelCandidateRunAnchors x ON x.AttemptId = m.AttemptId
JOIN Runs r ON r.Id = x.RunId JOIN AttentionSessions s ON s.SessionId = r.SessionId
WHERE json_extract(m.Body, '$.Policy.Kind') = 'Manual' AND json_extract(m.Body, '$.CandidateId') IS NULL
  AND r.State IN ('Queued','Running','AwaitingPermission')
UNION ALL
-- Runs: an unknown effect, an interruption not yet retried in an open Session, or an outcome.
SELECT 'Run', r.Id,
       CASE r.State WHEN 'ReconcileRequired' THEN 'Reconcile' ELSE r.State END, 'Run.' || r.State,
       json_object('Kind', 'Run', 'SessionId', r.SessionId, 'RunId', r.Id),
       r.SessionId, s.WorkspaceId, s.RecipeId, s.RecipeRevision, NULL
FROM Runs r JOIN AttentionSessions s ON s.SessionId = r.SessionId
WHERE r.State IN ('ReconcileRequired','Failed','Completed')
   OR (r.State = 'Interrupted' AND s.SessionState <> 'Closed'
       AND NOT EXISTS (SELECT 1 FROM Runs n WHERE n.SessionId = r.SessionId AND json_extract(n.Request, '$.AttemptOf') = r.Id))
UNION ALL
SELECT 'AgentExecution', e.Id,
       CASE e.State WHEN 'ReconcileRequired' THEN 'Reconcile' ELSE e.State END, 'AgentExecution.' || e.State,
       json_object('Kind', 'AgentExecution', 'SessionId', e.SessionId, 'AgentId', e.AgentId, 'ExecutionId', e.Id),
       e.SessionId, s.WorkspaceId, s.RecipeId, s.RecipeRevision, NULL
FROM AgentExecutions e JOIN AttentionSessions s ON s.SessionId = e.SessionId
WHERE e.State IN ('ReconcileRequired','Failed','Completed')
   OR (e.State = 'Interrupted' AND s.SessionState <> 'Closed')
UNION ALL
SELECT 'Job', j.Id,
       CASE j.State WHEN 'ReconcileRequired' THEN 'Reconcile' ELSE j.State END, 'Job.' || j.State,
       json_object('Kind', 'Job', 'SessionId', j.SessionId, 'JobId', j.Id),
       j.SessionId, s.WorkspaceId, s.RecipeId, s.RecipeRevision, NULL
FROM Jobs j JOIN AttentionSessions s ON s.SessionId = j.SessionId
WHERE j.State IN ('ReconcileRequired','Failed','Completed')
   OR (j.State = 'Interrupted' AND s.SessionState <> 'Closed');
CREATE TRIGGER AttentionRunInserted AFTER INSERT ON Runs BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('Run', NEW.Id);
  -- A new attempt ends the interruption it retries.
  INSERT OR IGNORE INTO AttentionDirty
  SELECT 'Run', json_extract(NEW.Request, '$.AttemptOf') WHERE json_extract(NEW.Request, '$.AttemptOf') IS NOT NULL;
END;
CREATE TRIGGER AttentionRunChanged AFTER UPDATE OF State ON Runs BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('Run', NEW.Id);
  INSERT OR IGNORE INTO AttentionDirty SELECT 'Approval', Id FROM Approvals WHERE RunId = NEW.Id;
  INSERT OR IGNORE INTO AttentionDirty SELECT 'WorkflowApproval', Id FROM WorkflowApprovals WHERE RunId = NEW.Id;
  INSERT OR IGNORE INTO AttentionDirty SELECT 'ModelSelection', AttemptId FROM ModelCandidateRunAnchors WHERE RunId = NEW.Id;
END;
CREATE TRIGGER AttentionRunDeleted AFTER DELETE ON Runs BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('Run', OLD.Id);
END;
CREATE TRIGGER AttentionExecutionWritten AFTER INSERT ON AgentExecutions BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('AgentExecution', NEW.Id);
END;
CREATE TRIGGER AttentionExecutionChanged AFTER UPDATE OF State ON AgentExecutions BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('AgentExecution', NEW.Id);
  INSERT OR IGNORE INTO AttentionDirty SELECT 'AgentApproval', Id FROM AgentApprovals WHERE ExecutionId = NEW.Id;
END;
CREATE TRIGGER AttentionExecutionDeleted AFTER DELETE ON AgentExecutions BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('AgentExecution', OLD.Id);
END;
CREATE TRIGGER AttentionJobWritten AFTER INSERT ON Jobs BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('Job', NEW.Id);
END;
CREATE TRIGGER AttentionJobChanged AFTER UPDATE OF State ON Jobs BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('Job', NEW.Id);
END;
CREATE TRIGGER AttentionJobDeleted AFTER DELETE ON Jobs BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('Job', OLD.Id);
END;
CREATE TRIGGER AttentionFireWritten AFTER INSERT ON TriggerFires BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('TriggerFire', NEW.Id);
END;
CREATE TRIGGER AttentionFireChanged AFTER UPDATE OF State, SessionId ON TriggerFires BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('TriggerFire', NEW.Id);
END;
CREATE TRIGGER AttentionFireDeleted AFTER DELETE ON TriggerFires BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('TriggerFire', OLD.Id);
END;
CREATE TRIGGER AttentionCronWritten AFTER INSERT ON SessionCrons BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('SessionCron', NEW.Id);
END;
CREATE TRIGGER AttentionCronChanged AFTER UPDATE OF State, Decision ON SessionCrons BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('SessionCron', NEW.Id);
END;
CREATE TRIGGER AttentionCronDeleted AFTER DELETE ON SessionCrons BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('SessionCron', OLD.Id);
END;
CREATE TRIGGER AttentionSelectionWritten AFTER INSERT ON ModelCandidateSelections BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('ModelSelection', NEW.AttemptId);
END;
CREATE TRIGGER AttentionSelectionChanged AFTER UPDATE OF Body ON ModelCandidateSelections BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('ModelSelection', NEW.AttemptId);
END;
CREATE TRIGGER AttentionSelectionAnchored AFTER INSERT ON ModelCandidateRunAnchors BEGIN
  INSERT OR IGNORE INTO AttentionDirty VALUES ('ModelSelection', NEW.AttemptId);
END;
CREATE TRIGGER AttentionSessionChanged AFTER UPDATE OF State ON Sessions BEGIN
  INSERT OR IGNORE INTO AttentionDirty SELECT 'Run', Id FROM Runs WHERE SessionId = NEW.Id AND State = 'Interrupted';
  INSERT OR IGNORE INTO AttentionDirty
  SELECT 'AgentExecution', Id FROM AgentExecutions WHERE SessionId = NEW.Id AND State = 'Interrupted';
  INSERT OR IGNORE INTO AttentionDirty SELECT 'Job', Id FROM Jobs WHERE SessionId = NEW.Id AND State = 'Interrupted';
END;
CREATE TRIGGER JobAdmissionClearedOnStateChange
AFTER UPDATE OF State ON Jobs
WHEN NEW.State <> 'Queued' AND NEW.Admission IS NOT NULL
BEGIN
    UPDATE Jobs SET Admission = NULL WHERE Id = NEW.Id;
END;
CREATE UNIQUE INDEX WorktreeLiveName ON Worktrees (WorkspaceId, Name) WHERE State IN ('Creating','Ready','Removing');
CREATE UNIQUE INDEX WorktreeHolder ON Sessions (WorktreeId) WHERE WorktreeId IS NOT NULL AND State <> 'Closed';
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
CREATE VIEW Approvals AS SELECT Id,SessionId,RunId,CallId,Body,State,Decider,Hook FROM ExecutionApprovals WHERE OwnerKind='Run';
CREATE VIEW AgentApprovals AS SELECT Id,SessionId,AgentId,ExecutionId,Epoch,CallId,Body,State,Consumed,Decider,Hook FROM ExecutionApprovals WHERE OwnerKind='Agent';
CREATE VIEW WorkflowApprovals AS SELECT Id,SessionId,RunId,JobId,StepPath,Attempt,CallId,Body,State,Consumed,Decider,Hook FROM ExecutionApprovals WHERE OwnerKind='Workflow';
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
CREATE UNIQUE INDEX RunApprovalCall ON ExecutionApprovals(RunId,CallId) WHERE OwnerKind='Run' AND State!='Expired';
CREATE UNIQUE INDEX AgentApprovalCall ON ExecutionApprovals(AgentId,ExecutionId,CallId,Epoch) WHERE OwnerKind='Agent' AND State!='Expired';
CREATE UNIQUE INDEX WorkflowApprovalCall ON ExecutionApprovals(JobId,StepPath,CallId,Attempt) WHERE OwnerKind='Workflow' AND State!='Expired';
CREATE VIEW UnresolvedToolAttempts AS
  SELECT 'Run' AS OwnerKind, RunId AS OwnerId, CallId, Intent AS Request, NULL AS Sequence
  FROM Calls WHERE DispatchRunId IS NOT NULL AND Result IS NULL AND Effect='Reconcile'
  UNION ALL
  SELECT 'Agent',ExecutionId,Id,Request,Sequence FROM AgentActivities
  WHERE Kind='Tool' AND Dispatched=1 AND Result IS NULL AND SideEffect!='None'
  UNION ALL
  SELECT 'Workflow',JobId,Id,Request,Sequence FROM WorkflowActivities
  WHERE Kind='Tool' AND Dispatched=1 AND Result IS NULL AND SideEffect!='None';
CREATE VIEW RecoverableApprovalTurns AS
  SELECT t.RunId,r.SessionId FROM RunApprovalTurns t
  JOIN Runs r ON r.Id=t.RunId JOIN Sessions s ON s.Id=r.SessionId
  WHERE r.State IN ('Queued','Running','AwaitingPermission') AND s.State IN ('Active','Paused','Pausing')
    AND EXISTS(SELECT 1 FROM Approvals a WHERE a.RunId=t.RunId AND a.CallId=t.CallId AND a.State!='Expired')
    AND NOT EXISTS(SELECT 1 FROM RunCancelIntents c WHERE c.RunId=t.RunId)
    AND NOT EXISTS(SELECT 1 FROM Calls c WHERE c.RunId=t.RunId AND c.DispatchRunId IS NOT NULL AND c.Result IS NULL)
    AND NOT EXISTS(SELECT 1 FROM BudgetSamples b WHERE b.Owner='run:'||t.RunId AND b.OutputTokens IS NULL);
CREATE VIEW GatewayCallPrincipals AS
SELECT c.Id, CASE json_extract(c.Body,'$.Spec.Intent.Owner.Kind')
    WHEN 'Client' THEN json_extract(c.Body,'$.Spec.Intent.Owner.PrincipalId')
    ELSE s.PrincipalId END AS PrincipalId
FROM GatewayCalls c LEFT JOIN Sessions s ON s.Id=json_extract(c.Body,'$.Spec.Intent.Owner.SessionId');
CREATE TRIGGER CaptureGatewayPrincipal AFTER INSERT ON GatewayCalls BEGIN
    UPDATE GatewayCalls SET AccountingPrincipal=(SELECT PrincipalId FROM GatewayCallPrincipals WHERE Id=NEW.Id) WHERE Id=NEW.Id;
END;
CREATE INDEX BudgetRunsByAccount ON RunBudgetLinks(AccountId,RunId);
CREATE VIEW WorkflowAccountSamples AS
SELECT l.AccountId,j.Id AS JobId,a.StepPath,a.Id AS ReservationId,
       a.ReservedTokens,a.OutputTokens,1 AS Turns
FROM RunBudgetLinks l JOIN Jobs j ON j.RunId=l.RunId
JOIN WorkflowActivities a ON a.JobId=j.Id WHERE a.Kind='Model'
UNION ALL
SELECT l.AccountId,j.Id,s.WorkflowStep,s.Id,s.ReservedTokens,s.OutputTokens,0
FROM RunBudgetLinks l JOIN Jobs j ON j.RunId=l.RunId
JOIN ModelSelectorSamples s ON s.WorkflowJob=j.Id WHERE s.Released=0;
CREATE TRIGGER ReleaseJobExecutionPermit AFTER UPDATE OF State ON Jobs
WHEN NEW.State NOT IN ('Running','ReconcileRequired')
BEGIN DELETE FROM JobExecutionPermits WHERE JobId=NEW.Id; END;
CREATE VIEW GatewayAccountOrigins(CallId,AccountId) AS
SELECT c.Id, CASE json_extract(c.Body,'$.Spec.Intent.Owner.Kind')
    WHEN 'Agent' THEN 'agent:'||json_extract(c.Body,'$.Spec.Intent.Owner.ExecutionId')
    ELSE l.AccountId END
FROM GatewayCalls c LEFT JOIN Jobs j ON json_extract(c.Body,'$.Spec.Intent.Owner.Kind') IN ('Workflow','Job') AND j.Id=json_extract(c.Body,'$.Spec.Intent.Owner.JobId')
LEFT JOIN RunBudgetLinks l ON l.RunId=coalesce(j.RunId,json_extract(c.Body,'$.Spec.Intent.Owner.RunId'));
CREATE INDEX GatewayAccountingOwner ON GatewayAccountingOwners(AccountId,CallId);
CREATE TRIGGER CaptureGatewayAccounting AFTER UPDATE OF AccountingPrincipal ON GatewayCalls
WHEN json_extract(NEW.Body,'$.Spec.Intent.Owner.Kind') <> 'Anonymous'
BEGIN
    INSERT INTO GatewayAccountingOwners
    WITH RECURSIVE chain(AccountId) AS (
        SELECT AccountId FROM GatewayAccountOrigins WHERE CallId=NEW.Id AND AccountId IS NOT NULL
        UNION SELECT h.ParentAccount FROM chain JOIN BudgetHolds h ON h.ChildAccount=chain.AccountId
    )
    SELECT NEW.Id,AccountId FROM chain
    UNION SELECT NEW.Id,'principal:'||NEW.AccountingPrincipal WHERE NEW.AccountingPrincipal IS NOT NULL
    UNION SELECT NEW.Id,'session:'||json_extract(NEW.Body,'$.Spec.Intent.Owner.SessionId') WHERE json_extract(NEW.Body,'$.Spec.Intent.Owner.SessionId') IS NOT NULL
    UNION SELECT NEW.Id,'job:'||json_extract(NEW.Body,'$.Spec.Intent.Owner.JobId') WHERE json_extract(NEW.Body,'$.Spec.Intent.Owner.Kind') IN ('Workflow','Job')
    UNION SELECT NEW.Id,'workflowStep:'||json_array(json_extract(NEW.Body,'$.Spec.Intent.Owner.JobId'),json_extract(NEW.Body,'$.Spec.Intent.Owner.StepId')) WHERE json_extract(NEW.Body,'$.Spec.Intent.Owner.Kind')='Workflow';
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
  SELECT (SELECT Sequence FROM AttentionCounter), 'Attention.Removed', i.Id, i.SessionId, i.WorkspaceId, i.RecipeId,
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
  SELECT (SELECT Sequence FROM AttentionCounter), 'Attention.Upserted', d.SourceKind || ':' || d.SourceId, d.Kind,
         d.Reason, d.Subject, d.SessionId, d.WorkspaceId, d.RecipeId, d.RecipeRevision, d.TriggerId,
         (SELECT Seq FROM Sessions WHERE Id = d.SessionId), strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
  FROM AttentionDesired d
  WHERE d.SourceKind = NEW.SourceKind AND d.SourceId = NEW.SourceId
    AND NOT EXISTS (SELECT 1 FROM AttentionItems i WHERE i.SourceKind = d.SourceKind AND i.SourceId = d.SourceId
                    AND i.Kind = d.Kind AND i.Reason = d.Reason);
  DELETE FROM AttentionItems
  WHERE Id = NEW.SourceKind || ':' || NEW.SourceId
    AND EXISTS (SELECT 1 FROM AttentionEvents e
                WHERE e.Sequence = (SELECT Sequence FROM AttentionCounter) AND e.EventKind = 'Attention.Upserted'
                  AND e.ItemId = NEW.SourceKind || ':' || NEW.SourceId);
  INSERT INTO AttentionItems(Id, SourceKind, SourceId, Kind, Reason, Subject, SessionId, WorkspaceId, RecipeId,
                                        RecipeRevision, TriggerId, SessionSequence, Sequence, CreatedAt)
  SELECT e.ItemId, NEW.SourceKind, NEW.SourceId, e.ItemKind, e.Reason, e.Subject, e.SessionId, e.WorkspaceId,
         e.RecipeId, e.RecipeRevision, e.TriggerId, e.SessionSequence, e.Sequence, e.CreatedAt
  FROM AttentionEvents e
  WHERE e.Sequence = (SELECT Sequence FROM AttentionCounter) AND e.EventKind = 'Attention.Upserted'
    AND e.ItemId = NEW.SourceKind || ':' || NEW.SourceId;
  -- Readers older than the retained events list again.
  DELETE FROM AttentionEvents WHERE Sequence <= (SELECT Sequence FROM AttentionCounter) - 10000;
  DELETE FROM AttentionDirty WHERE SourceKind = NEW.SourceKind AND SourceId = NEW.SourceId;
END;
CREATE INDEX PendingJobNotifications ON JobNotifications (SessionId, Consumed);
DELETE FROM "sqlite_sequence";
