-- An item whose kind changes replaces the former one. The conflict policy of the
-- statement that fires a trigger overrides those inside it, and objects are
-- marked with INSERT OR IGNORE, so the trigger removes the former item itself.
DROP TRIGGER attentionReconcile;
CREATE TRIGGER attentionReconcile AFTER INSERT ON attentionDirty BEGIN
  -- The object no longer needs an item: remove it.
  UPDATE attentionCounter SET sequence = sequence + 1
  WHERE EXISTS (SELECT 1 FROM attentionItems i WHERE i.sourceKind = NEW.sourceKind AND i.sourceId = NEW.sourceId)
    AND NOT EXISTS (SELECT 1 FROM attentionDesired d WHERE d.sourceKind = NEW.sourceKind AND d.sourceId = NEW.sourceId);
  INSERT INTO attentionEvents(sequence, eventKind, itemId, sessionId, workspaceId, recipeId, recipeRevision, triggerId)
  SELECT (SELECT sequence FROM attentionCounter), 'attention.removed', i.id, i.sessionId, i.workspaceId, i.recipeId,
         i.recipeRevision, i.triggerId
  FROM attentionItems i
  WHERE i.sourceKind = NEW.sourceKind AND i.sourceId = NEW.sourceId
    AND NOT EXISTS (SELECT 1 FROM attentionDesired d WHERE d.sourceKind = NEW.sourceKind AND d.sourceId = NEW.sourceId);
  DELETE FROM attentionItems
  WHERE sourceKind = NEW.sourceKind AND sourceId = NEW.sourceId
    AND NOT EXISTS (SELECT 1 FROM attentionDesired d WHERE d.sourceKind = NEW.sourceKind AND d.sourceId = NEW.sourceId);
  -- The object needs a new or different item: write it under the next sequence.
  UPDATE attentionCounter SET sequence = sequence + 1
  WHERE EXISTS (
    SELECT 1 FROM attentionDesired d
    WHERE d.sourceKind = NEW.sourceKind AND d.sourceId = NEW.sourceId
      AND NOT EXISTS (SELECT 1 FROM attentionItems i WHERE i.sourceKind = d.sourceKind AND i.sourceId = d.sourceId
                      AND i.kind = d.kind AND i.reason = d.reason));
  INSERT INTO attentionEvents(sequence, eventKind, itemId, itemKind, reason, subject, sessionId, workspaceId, recipeId,
                              recipeRevision, triggerId, sessionSequence, createdAt)
  SELECT (SELECT sequence FROM attentionCounter), 'attention.upserted', d.sourceKind || ':' || d.sourceId, d.kind,
         d.reason, d.subject, d.sessionId, d.workspaceId, d.recipeId, d.recipeRevision, d.triggerId,
         (SELECT seq FROM sessions WHERE id = d.sessionId), strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
  FROM attentionDesired d
  WHERE d.sourceKind = NEW.sourceKind AND d.sourceId = NEW.sourceId
    AND NOT EXISTS (SELECT 1 FROM attentionItems i WHERE i.sourceKind = d.sourceKind AND i.sourceId = d.sourceId
                    AND i.kind = d.kind AND i.reason = d.reason);
  DELETE FROM attentionItems
  WHERE id = NEW.sourceKind || ':' || NEW.sourceId
    AND EXISTS (SELECT 1 FROM attentionEvents e
                WHERE e.sequence = (SELECT sequence FROM attentionCounter) AND e.eventKind = 'attention.upserted'
                  AND e.itemId = NEW.sourceKind || ':' || NEW.sourceId);
  INSERT INTO attentionItems(id, sourceKind, sourceId, kind, reason, subject, sessionId, workspaceId, recipeId,
                                        recipeRevision, triggerId, sessionSequence, sequence, createdAt)
  SELECT e.itemId, NEW.sourceKind, NEW.sourceId, e.itemKind, e.reason, e.subject, e.sessionId, e.workspaceId,
         e.recipeId, e.recipeRevision, e.triggerId, e.sessionSequence, e.sequence, e.createdAt
  FROM attentionEvents e
  WHERE e.sequence = (SELECT sequence FROM attentionCounter) AND e.eventKind = 'attention.upserted'
    AND e.itemId = NEW.sourceKind || ':' || NEW.sourceId;
  -- Readers older than the retained events list again.
  DELETE FROM attentionEvents WHERE sequence <= (SELECT sequence FROM attentionCounter) - 10000;
  DELETE FROM attentionDirty WHERE sourceKind = NEW.sourceKind AND sourceId = NEW.sourceId;
END;

-- Items that kept a former kind.
INSERT OR IGNORE INTO attentionDirty(sourceKind, sourceId)
SELECT sourceKind, sourceId FROM attentionDesired UNION SELECT sourceKind, sourceId FROM attentionItems;
