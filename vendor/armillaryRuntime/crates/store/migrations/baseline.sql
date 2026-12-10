-- Complete schema of schema version 1. One definition per line: every table
-- is followed by its indexes, and tables appear after the tables they reference.
CREATE TABLE configs (
  kind TEXT NOT NULL,
  id TEXT NOT NULL,
  revision INTEGER NOT NULL CHECK (revision>0),
  body TEXT NOT NULL,
  PRIMARY KEY (kind, id, revision)
);
CREATE TABLE sessions (
  id TEXT PRIMARY KEY,
  state TEXT NOT NULL,
  workspaceId TEXT NOT NULL,
  snapshot TEXT NOT NULL,
  createdAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  seq INTEGER NOT NULL DEFAULT 0,
  retainedAfter INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE runs (
  id TEXT PRIMARY KEY,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  state TEXT NOT NULL,
  request TEXT NOT NULL,
  snapshot TEXT NOT NULL,
  error TEXT,
  idemKey TEXT NOT NULL,
  requestHash TEXT NOT NULL,
  createdAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  UNIQUE (sessionId, idemKey)
);
CREATE UNIQUE INDEX oneActiveRun ON runs (sessionId) WHERE state IN ('queued','running','awaitingPermission','reconcileRequired');
CREATE TABLE events (
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  sequence INTEGER NOT NULL,
  runId TEXT,
  callId TEXT,
  kind TEXT NOT NULL,
  payload TEXT NOT NULL,
  PRIMARY KEY (sessionId, sequence)
);
CREATE INDEX eventSessionKind ON events (sessionId, kind, sequence);
CREATE TABLE messages (
  ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  runId TEXT NOT NULL REFERENCES runs (id),
  body TEXT NOT NULL
);
CREATE INDEX messageSession ON messages (sessionId, ordinal);
CREATE INDEX messageRun ON messages (runId, ordinal);
CREATE TABLE calls (
  runId TEXT NOT NULL REFERENCES runs (id),
  callId TEXT NOT NULL,
  intent TEXT NOT NULL,
  effect TEXT NOT NULL,
  result TEXT,
  capture INTEGER NOT NULL CHECK (capture IN (0, 1)),
  PRIMARY KEY (runId, callId)
);
CREATE TABLE approvals (
  id TEXT PRIMARY KEY,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  runId TEXT NOT NULL REFERENCES runs (id),
  callId TEXT NOT NULL,
  body TEXT NOT NULL,
  state TEXT NOT NULL,
  UNIQUE (runId, callId)
);
CREATE TABLE checkpoints (
  runId TEXT PRIMARY KEY REFERENCES runs (id),
  label TEXT NOT NULL,
  sequence INTEGER NOT NULL,
  snapshot TEXT NOT NULL
);
CREATE TABLE artifacts (
  id TEXT PRIMARY KEY,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  sha256 TEXT NOT NULL,
  size INTEGER NOT NULL,
  body TEXT NOT NULL
);
CREATE TABLE jobs (
  ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  runId TEXT NOT NULL REFERENCES runs (id),
  callId TEXT NOT NULL,
  kind TEXT NOT NULL,
  state TEXT NOT NULL,
  preview TEXT NOT NULL,
  outcome TEXT,
  error TEXT,
  note TEXT,
  createdAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  updatedAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  outputCursor INTEGER NOT NULL DEFAULT 0,
  outputBytes INTEGER NOT NULL DEFAULT 0,
  outputTruncated INTEGER NOT NULL DEFAULT 0,
  cancelRequested INTEGER NOT NULL DEFAULT 0,
  UNIQUE (runId, callId),
  FOREIGN KEY (runId, callId) REFERENCES calls (runId, callId)
);
CREATE INDEX sessionJobs ON jobs (sessionId, ordinal);
CREATE TABLE jobOutput (
  jobId TEXT NOT NULL REFERENCES jobs (id),
  sequence INTEGER NOT NULL,
  stream TEXT NOT NULL CHECK (stream IN ('stdout','stderr')),
  text TEXT NOT NULL,
  PRIMARY KEY (jobId, sequence)
);
CREATE TABLE workflowActivities (
  sequence INTEGER PRIMARY KEY AUTOINCREMENT,
  jobId TEXT NOT NULL REFERENCES jobs (id),
  stepPath TEXT NOT NULL,
  id TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('model','tool')),
  state TEXT NOT NULL CHECK (state IN ('running','completed','interrupted')),
  attempt INTEGER NOT NULL CHECK (attempt BETWEEN 1 AND 3),
  request TEXT NOT NULL,
  result TEXT,
  reservedTokens INTEGER NOT NULL DEFAULT 0 CHECK (reservedTokens>=0),
  outputTokens INTEGER CHECK (outputTokens>=0),
  startedAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  updatedAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  sideEffect TEXT NOT NULL DEFAULT 'none' CHECK (sideEffect IN ('none','idempotent','reconcile')),
  preview TEXT,
  dispatched INTEGER NOT NULL DEFAULT 0 CHECK (dispatched IN (0, 1)),
  approvalId TEXT,
  reconciliationNote TEXT,
  modelDeadlineMs INTEGER CHECK (modelDeadlineMs IS NULL OR modelDeadlineMs>=0),
  capture INTEGER CHECK (capture IN (0, 1)),
  CHECK ((kind='tool')=(capture IS NOT NULL)),
  UNIQUE (jobId, stepPath, kind, id)
);
CREATE TABLE workflowMessages (
  ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
  jobId TEXT NOT NULL REFERENCES jobs (id),
  stepPath TEXT NOT NULL,
  id TEXT NOT NULL,
  body TEXT NOT NULL,
  UNIQUE (jobId, stepPath, id)
);
CREATE TABLE workflowApprovals (
  id TEXT PRIMARY KEY,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  runId TEXT NOT NULL REFERENCES runs (id),
  jobId TEXT NOT NULL REFERENCES jobs (id),
  stepPath TEXT NOT NULL,
  attempt INTEGER NOT NULL CHECK (attempt BETWEEN 1 AND 3),
  callId TEXT NOT NULL,
  body TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('pending','approved','denied','expired')),
  consumed INTEGER NOT NULL DEFAULT 0 CHECK (consumed IN (0, 1)),
  UNIQUE (jobId, stepPath, callId, attempt)
);
CREATE TABLE workflowSteps (
  jobId TEXT NOT NULL REFERENCES jobs (id),
  nodeId TEXT NOT NULL,
  stepPath TEXT NOT NULL,
  attempt INTEGER NOT NULL CHECK (attempt BETWEEN 1 AND 3),
  state TEXT NOT NULL CHECK (state IN ('running','completed','skipped','failed','interrupted','waiting')),
  input TEXT NOT NULL,
  output TEXT,
  error TEXT,
  startedAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  updatedAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  PRIMARY KEY (jobId, stepPath, attempt)
);
CREATE TABLE workflowWaits (
  jobId TEXT NOT NULL REFERENCES jobs (id),
  stepPath TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('timer','signal')),
  state TEXT NOT NULL CHECK (state IN ('waiting','ready','completed','cancelled','expired')),
  config TEXT NOT NULL,
  input TEXT NOT NULL,
  createdMs INTEGER NOT NULL,
  deadlineMs INTEGER NOT NULL,
  wakeMs INTEGER,
  signal TEXT,
  idempotencyKey TEXT,
  payload TEXT,
  PRIMARY KEY (jobId, stepPath)
);
CREATE INDEX workflowWaitDeadlines ON workflowWaits (state, deadlineMs, wakeMs);
CREATE TABLE triggers (
  id TEXT PRIMARY KEY,
  revision INTEGER NOT NULL,
  version INTEGER NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('enabled','paused','deleted')),
  nextNominalMs INTEGER,
  nextDueMs INTEGER,
  error TEXT,
  createdAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  updatedAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);
CREATE INDEX triggerDue ON triggers (state, nextDueMs);
CREATE TABLE triggerDefinitions (
  triggerId TEXT NOT NULL REFERENCES triggers (id),
  revision INTEGER NOT NULL,
  body TEXT NOT NULL,
  dependencyDigest TEXT NOT NULL,
  tzdbVersion TEXT NOT NULL,
  PRIMARY KEY (triggerId, revision)
);
CREATE TABLE triggerFires (
  ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  triggerId TEXT NOT NULL,
  revision INTEGER NOT NULL,
  occurrenceKey TEXT NOT NULL,
  requestHash TEXT NOT NULL,
  payload TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('pending','missed','submitted','skipped','failed')),
  nominalMs INTEGER NOT NULL,
  sessionKey TEXT NOT NULL UNIQUE,
  sessionId TEXT REFERENCES sessions (id),
  runId TEXT REFERENCES runs (id),
  error TEXT,
  createdAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  updatedAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  FOREIGN KEY (triggerId, revision) REFERENCES triggerDefinitions (triggerId, revision),
  UNIQUE (triggerId, occurrenceKey)
);
CREATE INDEX triggerPending ON triggerFires (state, ordinal);
CREATE TABLE sessionInputs (
  ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  idemKey TEXT NOT NULL,
  request TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('pending','consumed','withdrawn')),
  createdAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  runId TEXT REFERENCES runs (id),
  messageId TEXT REFERENCES messages (id),
  source TEXT,
  UNIQUE (sessionId, idemKey)
);
CREATE INDEX pendingSessionInputs ON sessionInputs (sessionId, ordinal) WHERE state='pending';
CREATE INDEX inputCronPending ON sessionInputs (sessionId, json_extract(source,'$.taskId'), state);
CREATE TABLE inputQueueBlocks (
  sessionId TEXT PRIMARY KEY REFERENCES sessions (id),
  reason TEXT NOT NULL
);
CREATE TABLE sessionCrons (
  ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  idemKey TEXT NOT NULL,
  request TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('scheduled','missed','completed','deleted','expired','stopped','blocked')),
  recurring INTEGER NOT NULL,
  durable INTEGER NOT NULL,
  fold TEXT NOT NULL,
  expiresMs INTEGER NOT NULL,
  createdMs INTEGER NOT NULL,
  nextMs INTEGER,
  lastFiredMs INTEGER,
  lastInputId TEXT REFERENCES sessionInputs (id),
  decision TEXT CHECK (decision IN ('run','skip')),
  error TEXT,
  tzdbVersion TEXT NOT NULL,
  UNIQUE (sessionId, idemKey)
);
CREATE INDEX sessionCronDue ON sessionCrons (state, nextMs);
CREATE TABLE sessionCronFires (
  ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  taskId TEXT NOT NULL REFERENCES sessionCrons (id),
  nominalMs INTEGER NOT NULL,
  acceptedMs INTEGER NOT NULL,
  inputId TEXT NOT NULL UNIQUE REFERENCES sessionInputs (id),
  UNIQUE (taskId, nominalMs)
);
CREATE TABLE runCancelIntents (
  runId TEXT PRIMARY KEY REFERENCES runs (id)
);
CREATE TABLE contextCompactions (
  ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  runId TEXT NOT NULL REFERENCES runs (id),
  throughOrdinal INTEGER NOT NULL,
  body TEXT NOT NULL
);
CREATE INDEX contextCompactionsSession ON contextCompactions (sessionId, ordinal);
CREATE TABLE automaticCompactionAttempts (
  ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  runId TEXT NOT NULL REFERENCES runs (id),
  state TEXT NOT NULL,
  body TEXT NOT NULL
);
CREATE INDEX automaticCompactionRun ON automaticCompactionAttempts (runId, ordinal);
CREATE INDEX automaticCompactionSession ON automaticCompactionAttempts (sessionId, ordinal);
CREATE TABLE automaticCompactionState (
  sessionId TEXT PRIMARY KEY REFERENCES sessions (id),
  consecutiveFailures INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE memoryDocuments (
  namespace TEXT NOT NULL,
  path TEXT NOT NULL,
  revision INTEGER NOT NULL CHECK (revision>0),
  bytes INTEGER NOT NULL CHECK (bytes>=0),
  body TEXT NOT NULL,
  PRIMARY KEY (namespace, path)
);
CREATE TABLE memoryReceipts (
  runId TEXT NOT NULL REFERENCES runs (id),
  callId TEXT NOT NULL,
  requestHash TEXT NOT NULL,
  body TEXT NOT NULL,
  PRIMARY KEY (runId, callId),
  FOREIGN KEY (runId, callId) REFERENCES calls (runId, callId)
);
CREATE TABLE agents (
  id TEXT PRIMARY KEY,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  parentAgentId TEXT REFERENCES agents (id),
  name TEXT,
  body TEXT NOT NULL,
  snapshot TEXT NOT NULL,
  UNIQUE (sessionId, name)
);
CREATE TABLE agentExecutions (
  ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  agentId TEXT NOT NULL REFERENCES agents (id),
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  state TEXT NOT NULL CHECK (state IN ('queued','running','waitingApproval','paused','completed','failed','cancelled','interrupted','reconcileRequired')),
  originKind TEXT NOT NULL,
  originId TEXT,
  body TEXT NOT NULL,
  epoch INTEGER NOT NULL DEFAULT 1 CHECK (epoch BETWEEN 1 AND 2147483647)
);
CREATE UNIQUE INDEX oneActiveAgentExecution ON agentExecutions (agentId) WHERE state IN ('queued','running','waitingApproval','paused','interrupted','reconcileRequired');
CREATE INDEX agentExecutionOwner ON agentExecutions (sessionId, agentId, ordinal);
CREATE TABLE agentAcceptances (
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  idemKey TEXT NOT NULL,
  requestHash TEXT NOT NULL,
  body TEXT NOT NULL,
  PRIMARY KEY (sessionId, idemKey)
);
CREATE TABLE agentBudgetAccounts (
  id TEXT PRIMARY KEY,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  limitTokens INTEGER NOT NULL CHECK (limitTokens>0),
  ownTokens INTEGER NOT NULL DEFAULT 0 CHECK (ownTokens>=0),
  reservedTokens INTEGER NOT NULL DEFAULT 0 CHECK (reservedTokens>=0),
  delegatedTokens INTEGER NOT NULL DEFAULT 0 CHECK (delegatedTokens>=0),
  turns INTEGER NOT NULL DEFAULT 0 CHECK (turns>=0),
  deadlineAt TEXT NOT NULL,
  maxTurns INTEGER NOT NULL DEFAULT 0 CHECK (maxTurns>=0),
  closed INTEGER NOT NULL DEFAULT 0 CHECK (closed IN (0, 1)),
  CHECK (ownTokens+reservedTokens+delegatedTokens<=limitTokens)
);
CREATE TABLE agentMessages (
  ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
  agentId TEXT NOT NULL REFERENCES agents (id),
  executionId TEXT NOT NULL REFERENCES agentExecutions (id),
  id TEXT NOT NULL,
  body TEXT NOT NULL,
  UNIQUE (agentId, id)
);
CREATE INDEX agentMessageOwner ON agentMessages (agentId, ordinal);
CREATE TABLE agentInbox (
  sequence INTEGER PRIMARY KEY AUTOINCREMENT,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  agentId TEXT NOT NULL REFERENCES agents (id),
  id TEXT NOT NULL UNIQUE,
  idemKey TEXT NOT NULL,
  requestHash TEXT NOT NULL,
  bytes INTEGER NOT NULL CHECK (bytes>0),
  state TEXT NOT NULL CHECK (state IN ('queued','consumed')),
  body TEXT NOT NULL,
  UNIQUE (agentId, idemKey)
);
CREATE INDEX agentInboxOwner ON agentInbox (agentId, state, sequence);
CREATE TABLE agentActivities (
  sequence INTEGER PRIMARY KEY AUTOINCREMENT,
  agentId TEXT NOT NULL REFERENCES agents (id),
  executionId TEXT NOT NULL REFERENCES agentExecutions (id),
  id TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('model','tool')),
  state TEXT NOT NULL CHECK (state IN ('running','completed','interrupted')),
  attempt INTEGER NOT NULL CHECK (attempt BETWEEN 1 AND 2147483647),
  request TEXT NOT NULL,
  result TEXT,
  reservedTokens INTEGER NOT NULL DEFAULT 0 CHECK (reservedTokens>=0),
  outputTokens INTEGER CHECK (outputTokens>=0),
  startedAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  updatedAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  sideEffect TEXT NOT NULL DEFAULT 'none' CHECK (sideEffect IN ('none','idempotent','reconcile')),
  preview TEXT,
  dispatched INTEGER NOT NULL DEFAULT 0 CHECK (dispatched IN (0, 1)),
  approvalId TEXT,
  reconciliationNote TEXT,
  capture INTEGER CHECK (capture IN (0, 1)),
  CHECK ((kind='tool')=(capture IS NOT NULL)),
  UNIQUE (agentId, executionId, kind, id)
);
CREATE INDEX agentActivityOwner ON agentActivities (agentId, executionId, sequence);
CREATE TABLE agentApprovals (
  id TEXT PRIMARY KEY,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  agentId TEXT NOT NULL REFERENCES agents (id),
  executionId TEXT NOT NULL REFERENCES agentExecutions (id),
  epoch INTEGER NOT NULL CHECK (epoch BETWEEN 1 AND 2147483647),
  callId TEXT NOT NULL,
  body TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('pending','approved','denied','expired')),
  consumed INTEGER NOT NULL DEFAULT 0 CHECK (consumed IN (0, 1)),
  UNIQUE (agentId, executionId, callId, epoch)
);
CREATE TABLE budgetHolds (
  childAccount TEXT PRIMARY KEY REFERENCES agentBudgetAccounts (id),
  parentAccount TEXT NOT NULL REFERENCES agentBudgetAccounts (id),
  allowance INTEGER NOT NULL CHECK (allowance>0),
  settled INTEGER NOT NULL DEFAULT 0 CHECK (settled IN (0, 1)),
  CHECK (childAccount!=parentAccount)
);
CREATE INDEX budgetChildOwner ON budgetHolds (parentAccount, settled);
CREATE TABLE runBudgetLinks (
  runId TEXT PRIMARY KEY REFERENCES runs (id),
  accountId TEXT NOT NULL REFERENCES agentBudgetAccounts (id)
);
CREATE TABLE budgetSamples (
  accountId TEXT NOT NULL REFERENCES agentBudgetAccounts (id),
  id TEXT NOT NULL,
  owner TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('main','summary')),
  reservedTokens INTEGER NOT NULL CHECK (reservedTokens>0),
  outputTokens INTEGER CHECK (outputTokens>=0 AND outputTokens<=reservedTokens),
  resultDigest TEXT,
  PRIMARY KEY (accountId, id),
  UNIQUE (owner, id),
  CHECK ((outputTokens IS NULL)=(resultDigest IS NULL))
);
CREATE INDEX budgetSampleOwner ON budgetSamples (owner, kind);
CREATE TABLE agentNotifications (
  executionId TEXT PRIMARY KEY REFERENCES agentExecutions (id),
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  originKind TEXT NOT NULL,
  originId TEXT,
  body TEXT NOT NULL,
  consumed INTEGER NOT NULL DEFAULT 0 CHECK (consumed IN (0, 1))
);
CREATE INDEX agentNotificationRecipient ON agentNotifications (sessionId, originKind, originId, consumed);
CREATE TABLE agentControls (
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  idemKey TEXT NOT NULL,
  requestHash TEXT NOT NULL,
  body TEXT NOT NULL,
  PRIMARY KEY (sessionId, idemKey)
);
CREATE TABLE agentStopIntents (
  executionId TEXT PRIMARY KEY REFERENCES agentExecutions (id)
);
CREATE TABLE memorySourceHeads (
  authority TEXT NOT NULL,
  spaceId TEXT NOT NULL,
  sourceId TEXT NOT NULL,
  revision INTEGER NOT NULL CHECK (revision>0),
  epoch INTEGER NOT NULL CHECK (epoch>0),
  deleted INTEGER NOT NULL CHECK (deleted IN (0, 1)),
  PRIMARY KEY (authority, spaceId, sourceId)
);
CREATE TABLE memorySourceVersions (
  authority TEXT NOT NULL,
  spaceId TEXT NOT NULL,
  sourceId TEXT NOT NULL,
  revision INTEGER NOT NULL CHECK (revision>0),
  bytes INTEGER NOT NULL CHECK (bytes>=0),
  body TEXT NOT NULL,
  content TEXT,
  PRIMARY KEY (authority, spaceId, sourceId, revision),
  FOREIGN KEY (authority, spaceId, sourceId) REFERENCES memorySourceHeads (authority, spaceId, sourceId)
);
CREATE TABLE memorySourceReceipts (
  authority TEXT NOT NULL,
  spaceId TEXT NOT NULL,
  operationId TEXT NOT NULL,
  requestHash TEXT NOT NULL,
  sourceId TEXT NOT NULL,
  revision INTEGER NOT NULL,
  PRIMARY KEY (authority, spaceId, operationId),
  FOREIGN KEY (authority, spaceId, sourceId, revision) REFERENCES memorySourceVersions (authority, spaceId, sourceId, revision)
);
CREATE TABLE memoryBackfillReceipts (
  authority TEXT NOT NULL,
  spaceId TEXT NOT NULL,
  operationId TEXT NOT NULL,
  requestHash TEXT NOT NULL,
  body TEXT NOT NULL,
  PRIMARY KEY (authority, spaceId, operationId)
);
CREATE TABLE memorySourceChanges (
  sequence INTEGER PRIMARY KEY AUTOINCREMENT,
  authority TEXT NOT NULL,
  spaceId TEXT NOT NULL,
  sourceId TEXT NOT NULL,
  revision INTEGER NOT NULL,
  FOREIGN KEY (authority, spaceId, sourceId, revision) REFERENCES memorySourceVersions (authority, spaceId, sourceId, revision)
);
CREATE INDEX memorySourceChangesSpace ON memorySourceChanges (authority, spaceId, sequence);
CREATE TABLE memoryGenerations (
  id TEXT PRIMARY KEY,
  authority TEXT NOT NULL,
  spaceId TEXT NOT NULL,
  workspaceId TEXT NOT NULL,
  archive TEXT NOT NULL,
  target TEXT NOT NULL,
  embedding TEXT,
  watermark INTEGER NOT NULL,
  operationId TEXT NOT NULL,
  requestHash TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('pending','running','ready','failed','cancelled')),
  attempt INTEGER NOT NULL DEFAULT 0,
  leaseEpoch INTEGER NOT NULL DEFAULT 0,
  leaseUntil INTEGER NOT NULL DEFAULT 0,
  errorCode TEXT,
  snapshot TEXT,
  UNIQUE (authority, spaceId, operationId)
);
CREATE INDEX memoryGenerationsReady ON memoryGenerations (state, leaseUntil);
CREATE TABLE memoryIndexSpaces (
  authority TEXT NOT NULL,
  spaceId TEXT NOT NULL,
  desired TEXT NOT NULL REFERENCES memoryGenerations (id),
  published TEXT REFERENCES memoryGenerations (id),
  PRIMARY KEY (authority, spaceId)
);
CREATE TABLE memoryGenerationSources (
  generationId TEXT NOT NULL REFERENCES memoryGenerations (id),
  sourceId TEXT NOT NULL,
  source TEXT NOT NULL,
  prepared INTEGER NOT NULL DEFAULT 0 CHECK (prepared IN (0, 1)),
  PRIMARY KEY (generationId, sourceId)
);
CREATE TABLE memoryGenerationChunks (
  generationId TEXT NOT NULL REFERENCES memoryGenerations (id),
  id TEXT NOT NULL,
  sourceId TEXT NOT NULL,
  body TEXT NOT NULL,
  rowDigest TEXT,
  written INTEGER NOT NULL DEFAULT 0 CHECK (written IN (0, 1)),
  PRIMARY KEY (generationId, id),
  FOREIGN KEY (generationId, sourceId) REFERENCES memoryGenerationSources (generationId, sourceId)
);
CREATE TABLE memoryQueries (
  id TEXT PRIMARY KEY,
  authority TEXT NOT NULL,
  spaceId TEXT NOT NULL,
  workspaceId TEXT NOT NULL,
  archive TEXT NOT NULL,
  request TEXT NOT NULL,
  operationId TEXT NOT NULL,
  requestHash TEXT NOT NULL,
  generationId TEXT NOT NULL REFERENCES memoryGenerations (id),
  generation TEXT NOT NULL,
  reranker TEXT,
  sourceWatermark INTEGER NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('pending','running','ready','failed','cancelled')),
  attempt INTEGER NOT NULL DEFAULT 0,
  leaseEpoch INTEGER NOT NULL DEFAULT 0,
  leaseUntil INTEGER NOT NULL DEFAULT 0,
  inFlight TEXT,
  errorCode TEXT,
  receipt TEXT,
  UNIQUE (authority, spaceId, operationId)
);
CREATE INDEX memoryQueryQueue ON memoryQueries (state, leaseUntil);
CREATE INDEX memoryQueryGeneration ON memoryQueries (generationId, state);
CREATE TABLE memoryQueryCheckpoints (
  queryId TEXT NOT NULL REFERENCES memoryQueries (id),
  stage TEXT NOT NULL CHECK (stage IN ('vector','candidates','ranked')),
  body TEXT NOT NULL,
  PRIMARY KEY (queryId, stage)
);
CREATE TABLE memoryIndexRetirements (
  generationId TEXT PRIMARY KEY REFERENCES memoryGenerations (id),
  state TEXT NOT NULL CHECK (state IN ('pending','running','removed','failed')),
  attempt INTEGER NOT NULL DEFAULT 0,
  leaseEpoch INTEGER NOT NULL DEFAULT 0,
  leaseUntil INTEGER NOT NULL DEFAULT 0,
  errorCode TEXT
);
CREATE TABLE memoryCaptures (
  sequence INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  authority TEXT NOT NULL,
  spaceId TEXT NOT NULL,
  sourceId TEXT NOT NULL,
  workspaceId TEXT NOT NULL,
  archive TEXT NOT NULL,
  policy TEXT NOT NULL,
  provenance TEXT NOT NULL,
  originSession TEXT GENERATED ALWAYS AS (json_extract(provenance,'$.sessionId')) STORED,
  originRun TEXT GENERATED ALWAYS AS (json_extract(provenance,'$.runId')) STORED,
  originKind TEXT GENERATED ALWAYS AS (json_extract(provenance,'$.kind')) STORED,
  originRecord TEXT GENERATED ALWAYS AS (json_extract(provenance,'$.recordId')) STORED,
  originBlock INTEGER GENERATED ALWAYS AS (COALESCE(json_extract(provenance,'$.blockIndex'), -1)) STORED,
  messageId TEXT REFERENCES messages (id),
  blockIndex INTEGER,
  callRunId TEXT,
  callId TEXT,
  state TEXT NOT NULL CHECK (state IN ('pending','running','captured','failed','cancelled')),
  attempt INTEGER NOT NULL DEFAULT 0,
  leaseEpoch INTEGER NOT NULL DEFAULT 0,
  leaseUntil INTEGER NOT NULL DEFAULT 0,
  nextAttemptAt INTEGER NOT NULL DEFAULT 0,
  errorCode TEXT,
  source TEXT,
  scopedInput TEXT,
  FOREIGN KEY (callRunId, callId) REFERENCES calls (runId, callId),
  UNIQUE (authority, spaceId, sourceId),
  CHECK ((messageId IS NOT NULL AND blockIndex IS NOT NULL AND callId IS NULL) OR (messageId IS NULL AND blockIndex IS NULL AND callId IS NOT NULL AND callRunId IS NOT NULL) OR scopedInput IS NOT NULL OR state IN ('captured','cancelled'))
);
CREATE INDEX memoryCaptureReady ON memoryCaptures (state, nextAttemptAt, leaseUntil, sequence);
CREATE INDEX memoryCaptureSpace ON memoryCaptures (authority, spaceId, sequence);
CREATE INDEX memoryCaptureOrigin ON memoryCaptures (authority, spaceId, originSession, originKind, originRun, originRecord, originBlock);
CREATE TABLE memoryPrivateContexts (
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  ownerKey TEXT NOT NULL,
  body TEXT NOT NULL,
  PRIMARY KEY (sessionId, ownerKey)
);
CREATE TABLE memoryPrivateBindings (
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  ownerKey TEXT NOT NULL,
  runId TEXT NOT NULL,
  kind TEXT NOT NULL,
  ownerId TEXT NOT NULL,
  ownerPath TEXT NOT NULL,
  snapshot TEXT NOT NULL,
  memoryDigest TEXT NOT NULL,
  PRIMARY KEY (sessionId, ownerKey),
  UNIQUE (kind, ownerId, ownerPath)
);
CREATE TABLE memorySigningIdentity (
  singleton INTEGER PRIMARY KEY CHECK (singleton=1),
  authority TEXT NOT NULL,
  key BLOB NOT NULL
);
CREATE TABLE memoryFederationGrants (
  id TEXT PRIMARY KEY,
  authority TEXT NOT NULL,
  spaceId TEXT NOT NULL,
  workspaceId TEXT NOT NULL,
  archive TEXT NOT NULL,
  operationId TEXT NOT NULL,
  requestHash TEXT NOT NULL,
  body TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('export','receive')),
  mode TEXT NOT NULL CHECK (mode IN ('transient','durable')),
  state TEXT NOT NULL CHECK (state IN ('active','ready','revoked','unavailable')),
  revision INTEGER NOT NULL DEFAULT 1,
  latestSequence INTEGER NOT NULL DEFAULT 0,
  sessionId TEXT REFERENCES sessions (id),
  submissionKey TEXT,
  runId TEXT REFERENCES runs (id),
  UNIQUE (authority, spaceId, workspaceId, operationId)
);
CREATE INDEX memoryFederationSubmission ON memoryFederationGrants (sessionId, submissionKey, mode, state);
CREATE TABLE memoryFederationPackets (
  grantId TEXT NOT NULL REFERENCES memoryFederationGrants (id),
  sequence INTEGER NOT NULL,
  operationId TEXT,
  packetDigest TEXT NOT NULL,
  body TEXT NOT NULL,
  PRIMARY KEY (grantId, sequence),
  UNIQUE (grantId, operationId)
);
CREATE TABLE memoryFederationSources (
  grantId TEXT NOT NULL REFERENCES memoryFederationGrants (id),
  originId TEXT NOT NULL,
  origin TEXT NOT NULL,
  recordDigest TEXT NOT NULL,
  authority TEXT NOT NULL,
  spaceId TEXT NOT NULL,
  sourceId TEXT NOT NULL,
  withdrawn INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (grantId, originId),
  UNIQUE (authority, spaceId, sourceId)
);
CREATE TABLE gatewayConfigVersions (
  kind TEXT NOT NULL CHECK (kind IN ('routes','policies','consumers','quotas','instances','prices')),
  id TEXT NOT NULL,
  revision INTEGER NOT NULL CHECK (revision>0),
  body TEXT NOT NULL,
  PRIMARY KEY (kind, id, revision)
);
CREATE TABLE gatewayConfigHeads (
  kind TEXT NOT NULL,
  id TEXT NOT NULL,
  revision INTEGER NOT NULL,
  PRIMARY KEY (kind, id),
  FOREIGN KEY (kind, id, revision) REFERENCES gatewayConfigVersions (kind, id, revision)
);
CREATE TABLE gatewayConfigOperations (
  operationId TEXT PRIMARY KEY,
  request TEXT NOT NULL,
  response TEXT NOT NULL
);
CREATE TABLE gatewayRouteNames (
  name TEXT PRIMARY KEY,
  routeId TEXT NOT NULL
);
CREATE TABLE gatewayConsumers (
  consumer TEXT PRIMARY KEY,
  configId TEXT NOT NULL UNIQUE
);
CREATE TABLE gatewayInstances (
  instanceId TEXT NOT NULL,
  instanceRevision INTEGER NOT NULL,
  configId TEXT NOT NULL UNIQUE,
  PRIMARY KEY (instanceId, instanceRevision)
);
CREATE TABLE gatewayRouteCounters (
  routeKey TEXT PRIMARY KEY,
  nextOrdinal INTEGER NOT NULL CHECK (nextOrdinal>=0)
);
CREATE TABLE gatewayCalls (
  id TEXT PRIMARY KEY,
  request TEXT NOT NULL,
  body TEXT NOT NULL,
  consumer TEXT NOT NULL,
  createdMs INTEGER NOT NULL,
  ownerRun TEXT GENERATED ALWAYS AS (CASE WHEN json_extract(body,'$.spec.intent.owner.kind')='run' THEN json_extract(body,'$.spec.intent.owner.runId') END) VIRTUAL
);
CREATE INDEX gatewayCallOwnerRun ON gatewayCalls (ownerRun) WHERE ownerRun IS NOT NULL;
CREATE TABLE gatewayAttempts (
  sequence INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  callId TEXT NOT NULL REFERENCES gatewayCalls (id),
  number INTEGER NOT NULL CHECK (number BETWEEN 1 AND 8),
  state TEXT NOT NULL CHECK (state IN ('prepared','dispatched','streaming','settled','cancelled','uncertain')),
  instanceId TEXT NOT NULL,
  consumer TEXT NOT NULL,
  createdMs INTEGER NOT NULL,
  admission TEXT NOT NULL,
  body TEXT NOT NULL,
  budgetAccount TEXT,
  budgetSample TEXT,
  workflowJob TEXT,
  workflowStep TEXT,
  workflowSample TEXT,
  modelConfirmed INTEGER NOT NULL DEFAULT 0,
  accountingError TEXT,
  UNIQUE (callId, number),
  UNIQUE (budgetAccount, budgetSample),
  UNIQUE (workflowJob, workflowStep, workflowSample),
  FOREIGN KEY (budgetAccount, budgetSample) REFERENCES budgetSamples (accountId, id)
);
CREATE INDEX gatewayAttemptTime ON gatewayAttempts (createdMs, sequence);
CREATE INDEX gatewayAttemptState ON gatewayAttempts (state, sequence);
CREATE TABLE gatewayResponses (
  attemptId TEXT PRIMARY KEY REFERENCES gatewayAttempts (id),
  body TEXT NOT NULL
);
CREATE TABLE gatewayScopes (
  attemptId TEXT NOT NULL REFERENCES gatewayAttempts (id),
  groupId TEXT NOT NULL,
  PRIMARY KEY (attemptId, groupId)
);
CREATE TABLE gatewayReservations (
  attemptId TEXT NOT NULL,
  groupId TEXT NOT NULL,
  metric TEXT NOT NULL,
  unit TEXT NOT NULL,
  currency TEXT NOT NULL,
  body TEXT NOT NULL,
  reserved TEXT NOT NULL,
  actual TEXT,
  status TEXT NOT NULL CHECK (status IN ('held','known','unknown')),
  PRIMARY KEY (attemptId, groupId, metric, unit, currency),
  FOREIGN KEY (attemptId, groupId) REFERENCES gatewayScopes (attemptId, groupId)
);
CREATE INDEX gatewayQuotaScope ON gatewayReservations (groupId, metric, unit, currency, status);
CREATE TABLE gatewaySettlements (
  operationId TEXT PRIMARY KEY,
  attemptId TEXT NOT NULL REFERENCES gatewayAttempts (id),
  request TEXT NOT NULL,
  response TEXT NOT NULL
);
CREATE TABLE gatewayUsageFacts (
  attemptId TEXT NOT NULL REFERENCES gatewayAttempts (id),
  metric TEXT NOT NULL,
  unit TEXT NOT NULL,
  currency TEXT NOT NULL,
  quantity TEXT,
  provenance TEXT NOT NULL,
  includedIn TEXT,
  PRIMARY KEY (attemptId, metric, unit, currency)
);
CREATE TABLE gatewayHealth (
  instanceId TEXT PRIMARY KEY,
  body TEXT NOT NULL
);
CREATE TABLE gatewayCooldowns (
  scope TEXT PRIMARY KEY,
  untilMs INTEGER NOT NULL
);
CREATE TABLE gatewayFailures (
  attemptId TEXT PRIMARY KEY REFERENCES gatewayAttempts (id),
  body TEXT NOT NULL
);
CREATE TABLE gatewayHealthOutcomes (
  attemptId TEXT PRIMARY KEY REFERENCES gatewayAttempts (id)
);
CREATE TABLE gatewayUsageObservations (
  attemptId TEXT PRIMARY KEY REFERENCES gatewayAttempts (id),
  body TEXT NOT NULL
);
CREATE TABLE gatewayModelSelections (
  id TEXT PRIMARY KEY,
  request TEXT NOT NULL,
  body TEXT NOT NULL
);
CREATE TABLE researchAccounts (
  accountId TEXT PRIMARY KEY REFERENCES agentBudgetAccounts (id),
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  requestLimit INTEGER NOT NULL CHECK (requestLimit>0),
  byteLimit INTEGER NOT NULL CHECK (byteLimit>0),
  requests INTEGER NOT NULL DEFAULT 0 CHECK (requests>=0 AND requests<=requestLimit),
  usedBytes INTEGER NOT NULL DEFAULT 0 CHECK (usedBytes>=0),
  reservedBytes INTEGER NOT NULL DEFAULT 0 CHECK (reservedBytes>=0),
  CHECK (usedBytes+reservedBytes<=byteLimit)
);
CREATE TABLE researchRequests (
  id TEXT PRIMARY KEY,
  accountId TEXT NOT NULL REFERENCES researchAccounts (accountId),
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  owner TEXT NOT NULL,
  callId TEXT NOT NULL,
  request TEXT NOT NULL,
  reservation TEXT NOT NULL,
  fence TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('reserved','dispatched','settled','released')),
  reservedBytes INTEGER NOT NULL CHECK (reservedBytes>0),
  usedBytes INTEGER CHECK (usedBytes>=0 AND usedBytes<=reservedBytes),
  result TEXT,
  UNIQUE (owner, callId),
  CHECK ((state='settled')=(result IS NOT NULL)),
  CHECK ((state='settled')=(usedBytes IS NOT NULL))
);
CREATE INDEX researchSessionRequests ON researchRequests (sessionId, accountId);
CREATE TABLE modelCandidateSelections (
  attemptId TEXT PRIMARY KEY REFERENCES gatewayResponses (attemptId),
  body TEXT NOT NULL
);
CREATE TABLE modelCandidateRunAnchors (
  attemptId TEXT PRIMARY KEY REFERENCES modelCandidateSelections (attemptId),
  runId TEXT NOT NULL REFERENCES runs (id),
  sourceDigest TEXT NOT NULL
);
CREATE TABLE runCandidateRecoveries (
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  operationId TEXT NOT NULL,
  requestHash TEXT NOT NULL,
  body TEXT NOT NULL,
  PRIMARY KEY (sessionId, operationId)
);
CREATE TABLE modelSelectorSamples (
  id TEXT PRIMARY KEY,
  owner TEXT NOT NULL,
  parentId TEXT NOT NULL,
  accountId TEXT REFERENCES agentBudgetAccounts (id),
  workflowJob TEXT REFERENCES jobs (id),
  workflowStep TEXT,
  reservedTokens INTEGER NOT NULL CHECK (reservedTokens>0),
  outputTokens INTEGER CHECK (outputTokens>=0 AND outputTokens<=reservedTokens),
  released INTEGER NOT NULL DEFAULT 0 CHECK (released IN (0, 1)),
  body TEXT NOT NULL,
  candidateAttempt TEXT REFERENCES gatewayAttempts (id),
  candidateDigest TEXT,
  selectorAttempt TEXT REFERENCES gatewayAttempts (id) DEFERRABLE INITIALLY DEFERRED,
  selectionError TEXT,
  UNIQUE (owner, parentId),
  CHECK ((accountId IS NOT NULL AND workflowJob IS NULL AND workflowStep IS NULL) OR (accountId IS NULL AND workflowJob IS NOT NULL AND workflowStep IS NOT NULL))
);
CREATE INDEX selectorAccount ON modelSelectorSamples (accountId, parentId);
CREATE INDEX selectorWorkflow ON modelSelectorSamples (workflowJob, workflowStep, parentId);
CREATE UNIQUE INDEX selectorAttemptIdentity ON modelSelectorSamples (selectorAttempt);
CREATE TABLE gatewayRemoteOperations (
  attemptId TEXT PRIMARY KEY REFERENCES gatewayAttempts (id),
  body TEXT NOT NULL
);
CREATE UNIQUE INDEX gatewayRemoteIdentity ON gatewayRemoteOperations (json_extract(body,'$.operation.origin.driver'), json_extract(body,'$.operation.origin.instance.id'), json_extract(body,'$.operation.origin.instance.revision'), json_extract(body,'$.operation.remoteId'));
CREATE TABLE gatewayOperationContexts (
  attemptId TEXT PRIMARY KEY REFERENCES gatewayAttempts (id),
  sourceDigest TEXT NOT NULL,
  deadlineMs INTEGER NOT NULL CHECK (deadlineMs>=0)
);
CREATE TABLE gatewayOperationRequests (
  attemptId TEXT PRIMARY KEY REFERENCES gatewayAttempts (id),
  body TEXT NOT NULL
);
CREATE TABLE gatewayOperationCleanup (
  attemptId TEXT PRIMARY KEY REFERENCES gatewayAttempts (id),
  nextMs INTEGER NOT NULL,
  failures INTEGER NOT NULL CHECK (failures>=0),
  lastCode TEXT
);
CREATE TABLE gatewayOperationFrames (
  attemptId TEXT NOT NULL REFERENCES gatewayAttempts (id),
  ordinal INTEGER NOT NULL CHECK (ordinal>=0),
  cursor TEXT NOT NULL,
  body TEXT NOT NULL,
  bytes INTEGER NOT NULL CHECK (bytes>0),
  PRIMARY KEY (attemptId, ordinal),
  UNIQUE (attemptId, cursor)
);
CREATE TABLE gatewayOperationInitial (
  attemptId TEXT PRIMARY KEY REFERENCES gatewayAttempts (id),
  body TEXT NOT NULL
);
CREATE TABLE summaryPrograms (
  id TEXT PRIMARY KEY,
  runId TEXT NOT NULL REFERENCES runs (id),
  state TEXT NOT NULL CHECK (state IN ('active','committed','closed')),
  body TEXT NOT NULL
);
CREATE UNIQUE INDEX summaryProgramActive ON summaryPrograms (runId) WHERE state='active';
