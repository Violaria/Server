CREATE TABLE recipeMembers (
  id TEXT PRIMARY KEY,
  family TEXT NOT NULL,
  active INTEGER NOT NULL CHECK(active IN (0,1))
);
CREATE INDEX recipeMembersFamily ON recipeMembers(family);
CREATE TABLE recipeLegacyBranches (
  family TEXT NOT NULL,
  revision INTEGER NOT NULL,
  member TEXT NOT NULL REFERENCES recipeMembers(id),
  PRIMARY KEY(family, revision)
);
