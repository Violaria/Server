-- Runs before the removal cascade of an anonymous Session. Its gateway calls keep
-- their accounting with an anonymous owner, and lose their results, recovery projections
-- and model selections.
-- Statements are split on semicolons, so comments here hold none.
UPDATE GatewayResponses SET Body=json_set(Body,'$.Payload',json('{}')) WHERE AttemptId IN (SELECT a.Id FROM GatewayAttempts a JOIN GatewayCalls c ON c.Id=a.CallId WHERE json_extract(c.Body,'$.Spec.Intent.Owner.SessionId')=?1);
DELETE FROM GatewayOperationFrames WHERE AttemptId IN (SELECT a.Id FROM GatewayAttempts a JOIN GatewayCalls c ON c.Id=a.CallId WHERE json_extract(c.Body,'$.Spec.Intent.Owner.SessionId')=?1);
DELETE FROM GatewayOperationInitial WHERE AttemptId IN (SELECT a.Id FROM GatewayAttempts a JOIN GatewayCalls c ON c.Id=a.CallId WHERE json_extract(c.Body,'$.Spec.Intent.Owner.SessionId')=?1);
DELETE FROM GatewayOperationRequests WHERE AttemptId IN (SELECT a.Id FROM GatewayAttempts a JOIN GatewayCalls c ON c.Id=a.CallId WHERE json_extract(c.Body,'$.Spec.Intent.Owner.SessionId')=?1);
DELETE FROM GatewayOperationContexts WHERE AttemptId IN (SELECT a.Id FROM GatewayAttempts a JOIN GatewayCalls c ON c.Id=a.CallId WHERE json_extract(c.Body,'$.Spec.Intent.Owner.SessionId')=?1);
DELETE FROM GatewayOperationCleanup WHERE AttemptId IN (SELECT a.Id FROM GatewayAttempts a JOIN GatewayCalls c ON c.Id=a.CallId WHERE json_extract(c.Body,'$.Spec.Intent.Owner.SessionId')=?1);
DELETE FROM GatewayRemoteOperations WHERE AttemptId IN (SELECT a.Id FROM GatewayAttempts a JOIN GatewayCalls c ON c.Id=a.CallId WHERE json_extract(c.Body,'$.Spec.Intent.Owner.SessionId')=?1);
DELETE FROM GatewayModelSelections WHERE json_extract(Body,'$.Intent.Owner.SessionId')=?1;
DELETE FROM GatewayAccountingOwners WHERE CallId IN (SELECT Id FROM GatewayCalls WHERE json_extract(Body,'$.Spec.Intent.Owner.SessionId')=?1);
UPDATE GatewayCalls SET AccountingPrincipal=NULL,Request=json_set(Request,'$.Intent.Owner',json('{"Kind":"Anonymous"}')), Body=json_set(Body,'$.Spec.Intent.Owner',json('{"Kind":"Anonymous"}')) WHERE json_extract(Body,'$.Spec.Intent.Owner.SessionId')=?1;
INSERT INTO ScreenTime(Owner,SessionId,Kind,Hour,Milliseconds) SELECT Owner,'',Kind,Hour,Milliseconds FROM ScreenTime WHERE SessionId=?1 ON CONFLICT(Owner,SessionId,Kind,Hour) DO UPDATE SET Milliseconds=Milliseconds+excluded.Milliseconds;
DELETE FROM ScreenTime WHERE SessionId=?1;
