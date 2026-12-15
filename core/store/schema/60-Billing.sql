-- Billing policy revisions never change after publication.
CREATE TABLE GatewayBilling (
    Kind TEXT NOT NULL CHECK(Kind IN ('Reporting','Instance','ExchangeRates')),
    Id TEXT NOT NULL,
    Revision INTEGER NOT NULL CHECK(Revision > 0),
    ActiveMs INTEGER NOT NULL CHECK(ActiveMs >= 0),
    Body TEXT NOT NULL CHECK(json_valid(Body)),
    PRIMARY KEY(Kind,Id,Revision)
);
CREATE INDEX GatewayBillingEffective ON GatewayBilling(Kind,Id,ActiveMs DESC,Revision DESC);
CREATE TABLE GatewayReestimates (
    AttemptId TEXT PRIMARY KEY NOT NULL REFERENCES GatewayAttempts(Id),
    Body TEXT NOT NULL CHECK(json_valid(Body))
);
