-- Association history deliberately survives the removal of a paired node.
CREATE TABLE Phones (
    PrincipalId TEXT NOT NULL, PhoneId TEXT NOT NULL, Revision INTEGER NOT NULL CHECK(Revision>0),
    State TEXT NOT NULL CHECK(State IN ('Active','Frozen','Retired')),
    Control TEXT NOT NULL DEFAULT 'Unknown', Outcome TEXT NOT NULL DEFAULT 'None',
    Receipt TEXT, Changing TEXT, LeaseOwner TEXT, LeaseConnection TEXT,
    LeaseGeneration INTEGER, LeaseUntil INTEGER,
    PRIMARY KEY(PrincipalId,PhoneId)
);
CREATE TABLE PhoneBindings (
    PrincipalId TEXT NOT NULL, PhoneId TEXT NOT NULL, Revision INTEGER NOT NULL,
    DeviceId TEXT NOT NULL, Registration TEXT NOT NULL, NodeName TEXT NOT NULL,
    Report TEXT NOT NULL CHECK(json_valid(Report)), Legacy INTEGER NOT NULL,
    PRIMARY KEY(PrincipalId,PhoneId,Revision),
    UNIQUE(PrincipalId,DeviceId,Registration),
    FOREIGN KEY(PrincipalId,PhoneId) REFERENCES Phones(PrincipalId,PhoneId)
);
CREATE TABLE PhoneChanges (
    PrincipalId TEXT NOT NULL, RequestId TEXT NOT NULL, Digest TEXT NOT NULL,
    PhoneId TEXT NOT NULL, Candidate TEXT, Result TEXT,
    UNIQUE(PrincipalId,Candidate),
    PRIMARY KEY(PrincipalId,RequestId)
);
