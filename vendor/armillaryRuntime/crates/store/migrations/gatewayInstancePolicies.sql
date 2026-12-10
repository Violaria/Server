-- The gateway instance policy kind is 'instancePolicies'. Its rows, their
-- bodies and the recorded publish operations take the kind's name.
CREATE TABLE gatewayConfigVersionsRenamed (
  kind TEXT NOT NULL CHECK (kind IN ('routes','policies','consumers','quotas','instancePolicies','prices')),
  id TEXT NOT NULL,
  revision INTEGER NOT NULL CHECK (revision>0),
  body TEXT NOT NULL,
  PRIMARY KEY (kind, id, revision)
);
INSERT INTO gatewayConfigVersionsRenamed (kind, id, revision, body)
SELECT
  CASE kind WHEN 'instances' THEN 'instancePolicies' ELSE kind END,
  id,
  revision,
  CASE kind WHEN 'instances' THEN json_set(body, '$.kind', 'instancePolicies') ELSE body END
FROM gatewayConfigVersions;
CREATE TABLE gatewayConfigHeadsRenamed (
  kind TEXT NOT NULL,
  id TEXT NOT NULL,
  revision INTEGER NOT NULL,
  PRIMARY KEY (kind, id),
  FOREIGN KEY (kind, id, revision) REFERENCES gatewayConfigVersionsRenamed (kind, id, revision)
);
INSERT INTO gatewayConfigHeadsRenamed (kind, id, revision)
SELECT CASE kind WHEN 'instances' THEN 'instancePolicies' ELSE kind END, id, revision
FROM gatewayConfigHeads;
DROP TABLE gatewayConfigHeads;
DROP TABLE gatewayConfigVersions;
ALTER TABLE gatewayConfigVersionsRenamed RENAME TO gatewayConfigVersions;
ALTER TABLE gatewayConfigHeadsRenamed RENAME TO gatewayConfigHeads;
UPDATE gatewayConfigOperations
SET
  request = json_set(request, '$.configuration.kind', 'instancePolicies'),
  response = json_set(response, '$.kind', 'instancePolicies')
WHERE json_extract(response, '$.kind') = 'instances';
