-- Time the Sessions of an owner spent listening and operating devices, by hour.
CREATE TABLE ScreenTime (
    Owner TEXT NOT NULL, SessionId TEXT NOT NULL,
    Kind TEXT NOT NULL CHECK(Kind IN ('Listen','Operate')),
    Hour INTEGER NOT NULL, Milliseconds INTEGER NOT NULL CHECK(Milliseconds>=0),
    PRIMARY KEY (Owner,SessionId,Kind,Hour)
) WITHOUT ROWID;
CREATE INDEX ScreenTimeHours ON ScreenTime(Hour);
CREATE TABLE ScreenAllowances (
    Owner TEXT PRIMARY KEY, Revision INTEGER NOT NULL CHECK(Revision>0),
    WeekMinutes INTEGER CHECK(WeekMinutes>0), SessionMinutes INTEGER CHECK(SessionMinutes>0)
) WITHOUT ROWID;
