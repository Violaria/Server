-- Runs before the removal cascade of an anonymous Session. Its gateway calls keep
-- their accounting with an anonymous owner, and lose their results, recovery projections
-- and model selections.
-- Statements are split on semicolons, so comments here hold none.
UPDATE gatewayResponses SET body=json_set(body,'$.payload',json('{}')) WHERE attemptId IN (SELECT a.id FROM gatewayAttempts a JOIN gatewayCalls c ON c.id=a.callId WHERE json_extract(c.body,'$.spec.intent.owner.sessionId')=?1);
DELETE FROM gatewayOperationFrames WHERE attemptId IN (SELECT a.id FROM gatewayAttempts a JOIN gatewayCalls c ON c.id=a.callId WHERE json_extract(c.body,'$.spec.intent.owner.sessionId')=?1);
DELETE FROM gatewayOperationInitial WHERE attemptId IN (SELECT a.id FROM gatewayAttempts a JOIN gatewayCalls c ON c.id=a.callId WHERE json_extract(c.body,'$.spec.intent.owner.sessionId')=?1);
DELETE FROM gatewayOperationRequests WHERE attemptId IN (SELECT a.id FROM gatewayAttempts a JOIN gatewayCalls c ON c.id=a.callId WHERE json_extract(c.body,'$.spec.intent.owner.sessionId')=?1);
DELETE FROM gatewayOperationContexts WHERE attemptId IN (SELECT a.id FROM gatewayAttempts a JOIN gatewayCalls c ON c.id=a.callId WHERE json_extract(c.body,'$.spec.intent.owner.sessionId')=?1);
DELETE FROM gatewayOperationCleanup WHERE attemptId IN (SELECT a.id FROM gatewayAttempts a JOIN gatewayCalls c ON c.id=a.callId WHERE json_extract(c.body,'$.spec.intent.owner.sessionId')=?1);
DELETE FROM gatewayRemoteOperations WHERE attemptId IN (SELECT a.id FROM gatewayAttempts a JOIN gatewayCalls c ON c.id=a.callId WHERE json_extract(c.body,'$.spec.intent.owner.sessionId')=?1);
DELETE FROM gatewayModelSelections WHERE json_extract(body,'$.intent.owner.sessionId')=?1;
DELETE FROM gatewayAccountingOwners WHERE callId IN (SELECT id FROM gatewayCalls WHERE json_extract(body,'$.spec.intent.owner.sessionId')=?1);
UPDATE gatewayCalls SET accountingPrincipal=NULL,request=json_set(request,'$.intent.owner',json('{"kind":"anonymous"}')), body=json_set(body,'$.spec.intent.owner',json('{"kind":"anonymous"}')) WHERE json_extract(body,'$.spec.intent.owner.sessionId')=?1;
