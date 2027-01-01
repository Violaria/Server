-- Changing the receiver invalidates a configuration without losing its history.
CREATE TABLE ScreenConfigurations (
    PrincipalId TEXT NOT NULL, TargetId TEXT NOT NULL,
    BindingRevision INTEGER NOT NULL CHECK(BindingRevision>0),
    Revision INTEGER NOT NULL CHECK(Revision>0),
    Configuration TEXT NOT NULL CHECK(json_valid(Configuration)),
    PRIMARY KEY (PrincipalId,TargetId,BindingRevision)
);
