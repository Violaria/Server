//! The directory owns identity. Node reports are evidence of availability only.
use super::*;
mod ScreenInputs;
mod Screens;
use ArmillaryServerPorts::MobileCall;
use ArmillaryServerPorts::StableJson::Digest as Hash;
use std::collections::BTreeSet;
use tokio::sync::mpsc::Sender;

fn Stale() -> Fault {
    Fault::New(
        "Phone.Stale",
        "Refresh the directory and verify the binding",
    )
}
fn Busy() -> Fault {
    Fault::New("Phone.Busy", "A phone operation needs reconciliation")
}

pub(crate) async fn Import(Db: &mut SqliteConnection) -> Result<()> {
    let Nodes = sqlx::query(
        "SELECT PrincipalId,Id,Name,Capabilities FROM Devices WHERE Capabilities IS NOT NULL",
    )
    .fetch_all(&mut *Db)
    .await
    .map_err(Database)?;
    for Node in Nodes {
        let Owner: &str = Node.get("PrincipalId");
        let Device: &str = Node.get("Id");
        let Some(Reports) = Decode::<DeviceCapabilities>(Node.get("Capabilities"))?.Phones else {
            continue;
        };
        CheckPhones(&Reports)?;
        for Report in Reports {
            let Phone = Hash(&("Phone", Owner, Device, &Report.Registration));
            let Insert=sqlx::query("INSERT INTO Phones(PrincipalId,PhoneId,Revision,State) VALUES(?,?,1,'Active') ON CONFLICT DO NOTHING")
                .bind(Owner).bind(&Phone).execute(&mut *Db).await.map_err(Database)?;
            if Insert.rows_affected() == 1 {
                sqlx::query("INSERT INTO PhoneBindings VALUES(?,?,1,?,?,?,?,1)")
                    .bind(Owner)
                    .bind(Phone)
                    .bind(Device)
                    .bind(&Report.Registration)
                    .bind(Node.get::<&str, _>("Name"))
                    .bind(Encode(&Report)?)
                    .execute(&mut *Db)
                    .await
                    .map_err(Database)?;
            }
        }
    }
    Ok(())
}

pub struct Endpoint {
    pub Device: String,
    pub Name: String,
    pub Report: PhoneReport,
}

fn Same(A: &PhoneReport, B: &PhoneReport) -> bool {
    A.Registration == B.Registration
        && A.Kind == B.Kind
        && A.RemoteHandoff == B.RemoteHandoff
        && A.Applications == B.Applications
        && (A.Trust.is_none() || A.Trust == B.Trust)
}

fn View(Id: String, R: PhoneReport) -> PhoneView {
    PhoneView {
        PhoneId: Id,
        Name: R.Name,
        Applications: R.Applications,
        State: R.State,
        Kind: R.Kind,
        RemoteHandoff: R.RemoteHandoff,
    }
}

fn Expiry() -> u64 {
    let Period = LimitPhoneCandidateSeconds * 1000;
    (chrono::Utc::now().timestamp_millis() as u64 / Period + 1) * Period
}

fn Reservation(E: &Endpoint) -> String {
    Hash(&(
        &E.Device,
        &E.Report.Registration,
        &E.Report.Trust,
        &E.Report.Kind,
        &E.Report.Applications,
        E.Report.RemoteHandoff,
    ))
}

fn Token(Owner: &str, E: &Endpoint, Expires: u64) -> String {
    Hash(&("PhoneCandidate", Owner, &E.Device, &E.Report, Expires))
}

pub(super) struct Link {
    Owner: String,
    Name: String,
    Reports: Vec<PhoneReport>,
    Calls: Sender<MobileCall>,
}

pub struct Connection {
    Store: Store,
    Node: String,
}
impl Drop for Connection {
    fn drop(&mut self) {
        if let Ok(mut Links) = self.Store.MobileLinks.write() {
            Links.remove(&self.Node);
        }
    }
}
impl Connection {
    pub fn Update(&self, Reports: Vec<PhoneReport>) -> Result<()> {
        if !Reports.is_empty() {
            CheckPhones(&Reports)?;
        }
        let mut Links = self.Store.MobileLinks.write().map_err(|_| Stale())?;
        Links.get_mut(&self.Node).ok_or_else(Stale)?.Reports = Reports;
        Ok(())
    }
}
impl Store {
    pub fn ConnectMobile(
        &self,
        Owner: &str,
        Node: &str,
        Name: &str,
        Calls: Sender<MobileCall>,
        Reports: Vec<PhoneReport>,
    ) -> Result<Connection> {
        if !Reports.is_empty() {
            CheckPhones(&Reports)?;
        }
        let mut Links = self.MobileLinks.write().map_err(|_| Stale())?;
        if Links.contains_key(Node) {
            return Err(Busy());
        }
        Links.insert(
            Node.into(),
            Link {
                Owner: Owner.into(),
                Name: Name.into(),
                Reports,
                Calls,
            },
        );
        Ok(Connection {
            Store: self.clone(),
            Node: Node.into(),
        })
    }
    pub fn MobileSender(&self, Node: &str) -> Option<Sender<MobileCall>> {
        self.MobileLinks
            .read()
            .ok()?
            .get(Node)
            .map(|L| L.Calls.clone())
    }
    fn Endpoints(&self, Owner: &str) -> Result<Vec<Endpoint>> {
        let mut Entries = Vec::new();
        for (Id, Link) in self.MobileLinks.read().map_err(|_| Stale())?.iter() {
            if Link.Owner == Owner && !Link.Calls.is_closed() {
                Entries.extend(Link.Reports.iter().map(|Report| Endpoint {
                    Device: Id.clone(),
                    Name: Link.Name.clone(),
                    Report: Report.clone(),
                }));
            }
        }
        Ok(Entries)
    }
}
async fn Candidates(
    Store: &Store,
    Db: &mut SqliteConnection,
    Owner: &str,
) -> Result<Vec<Endpoint>> {
    let Used: std::collections::BTreeSet<(String, String)> =
        sqlx::query_as("SELECT DeviceId,Registration FROM PhoneBindings WHERE PrincipalId=?")
            .bind(Owner)
            .fetch_all(&mut *Db)
            .await
            .map_err(Database)?
            .into_iter()
            .collect();
    Ok(Store
        .Endpoints(Owner)?
        .into_iter()
        .filter(|E| {
            E.Report.Trust.is_some()
                && E.Report.State == PhoneState::Connected
                && !Used.contains(&(E.Device.clone(), E.Report.Registration.clone()))
        })
        .collect())
}

async fn Directory(
    Db: &mut SqliteConnection,
    Owner: &str,
    Store: &Store,
) -> Result<Vec<PhoneResource>> {
    let Nodes = Store.Endpoints(Owner)?;
    let mut Items = Vec::new();
    let Rows = sqlx::query(
        "SELECT p.*,b.DeviceId,b.NodeName,b.Report,b.Legacy
                         FROM Phones p JOIN PhoneBindings b USING(PrincipalId,PhoneId,Revision)
                         WHERE PrincipalId=? ORDER BY p.rowid",
    )
    .bind(Owner)
    .fetch_all(Db)
    .await
    .map_err(Database)?;
    for Row in Rows {
        let Device: String = Row.get("DeviceId");
        let mut R: PhoneReport = Decode(Row.get("Report"))?;
        let mut Binding: String = Row.get("State");
        let mut NodeName = Row.get("NodeName");
        R.State = PhoneState::Offline;
        if Binding != "Retired" {
            if let Some(E) = Nodes
                .iter()
                .find(|E| E.Device == Device && Same(&E.Report, &R))
            {
                NodeName = E.Name.clone();
                R.State = E.Report.State.clone();
                R.Name = E.Report.Name.clone();
            } else if Binding == "Active" {
                Binding = "Unavailable".into();
            }
        }
        Items.push(PhoneResource {
            CanWatch: None,
            Phone: View(Row.get("PhoneId"), R),
            Device,
            NodeName,
            Binding,
            BindingRevision: Row.get::<i64, _>("Revision") as u64,
            Control: match Row.get::<&str, _>("Control") {
                "Busy"
                    if Row
                        .get::<Option<i64>, _>("LeaseUntil")
                        .is_some_and(|T| T < chrono::Utc::now().timestamp_millis()) =>
                {
                    "Unknown".into()
                }
                Other => Other.into(),
            },
            Outcome: Row.get("Outcome"),
            Legacy: Row.get("Legacy"),
        });
    }
    Ok(Items)
}

impl Store {
    pub async fn PhoneResources(&self, Owner: &str) -> Result<Vec<PhoneResource>> {
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        Directory(&mut Tx, Owner, self).await
    }
    pub async fn DiscoveryNodes(&self, Owner: &str) -> Result<Vec<PhoneNode>> {
        Ok(self
            .MobileLinks
            .read()
            .map_err(|_| Stale())?
            .iter()
            .filter(|(_, Link)| Link.Owner == Owner && !Link.Calls.is_closed())
            .enumerate()
            .map(|(Index, (Node, Link))| PhoneNode {
                Device: Node.clone(),
                Name: Link.Name.clone(),
                Number: (Index + 1) as u64,
            })
            .collect())
    }

    pub async fn PhoneCandidates(&self, Owner: &str) -> Result<Vec<PhoneCandidate>> {
        self.MatchingCandidates(Owner, None).await
    }

    pub async fn MatchingCandidates(
        &self,
        Owner: &str,
        Registration: Option<(&str, &str)>,
    ) -> Result<Vec<PhoneCandidate>> {
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        let ExpiresMs = Expiry();
        Ok(Candidates(self, &mut Tx, Owner)
            .await?
            .into_iter()
            .filter(|E| {
                Registration
                    .is_none_or(|(Device, Id)| E.Device == Device && E.Report.Registration == Id)
            })
            .map(|E| PhoneCandidate {
                Token: Token(Owner, &E, ExpiresMs),
                ExpiresMs,
                Device: E.Device,
                NodeName: E.Name,
                Name: E.Report.Name,
                Kind: E.Report.Kind,
                Applications: E.Report.Applications,
            })
            .collect())
    }

    pub async fn PhoneEndpoint(
        &self,
        Owner: &str,
        Phone: &str,
        Frozen: bool,
    ) -> Result<Option<Endpoint>> {
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        let Row=sqlx::query("SELECT DeviceId,Report FROM Phones JOIN PhoneBindings USING(PrincipalId,PhoneId,Revision) WHERE PrincipalId=? AND PhoneId=? AND State=?")
            .bind(Owner).bind(Phone).bind(if Frozen {"Frozen"} else {"Active"}).fetch_optional(&mut *Tx).await.map_err(Database)?;
        let Some(Row) = Row else { return Ok(None) };
        let R: PhoneReport = Decode(Row.get("Report"))?;
        Ok(self
            .Endpoints(Owner)?
            .into_iter()
            .find(|E| E.Device == Row.get::<&str, _>("DeviceId") && Same(&E.Report, &R)))
    }

    pub async fn OperatorPhone(
        &self,
        Owner: &str,
        Device: &str,
        Phone: &str,
    ) -> Result<Option<PhoneReport>> {
        Ok(self
            .PhoneEndpoint(Owner, Phone, false)
            .await?
            .filter(|E| E.Device == Device)
            .map(|E| E.Report))
    }
    /// Reserve the change before contacting either node. No SQL transaction
    /// stays open during a network call.
    pub async fn BeginPhoneChange(&self, Owner: &str, Change: &Change<'_>) -> Result<Stage> {
        let mut Tx = BeginImmediate(&self.Pool).await.map_err(Database)?;
        let Key = Hash(&(Change.Target, Change.Token));
        let Saved = sqlx::query("SELECT * FROM PhoneChanges WHERE PrincipalId=? AND RequestId=?")
            .bind(Owner)
            .bind(Change.Request)
            .fetch_optional(&mut *Tx)
            .await
            .map_err(Database)?;
        if let Some(Row) = &Saved {
            if Row.get::<&str, _>("Digest") != Key {
                return Err(Stale());
            }
            if let Some(Text) = Row.get::<Option<&str>, _>("Result") {
                return Ok(Stage::Done(Decode(Text)?));
            }
        }
        let Next = if let Some(Code) = Change.Token {
            let Reserved = Saved
                .as_ref()
                .and_then(|R| R.get::<Option<&str>, _>("Candidate"));
            Some(
                Candidates(self, &mut Tx, Owner)
                    .await?
                    .into_iter()
                    .find(|E| match Reserved {
                        Some(Expected) => Reservation(E) == Expected,
                        None => Token(Owner, E, Expiry()) == Code,
                    })
                    .ok_or_else(Stale)?,
            )
        } else {
            None
        };
        let (Phone, Revision) = if let Some((Phone, Rev)) = Change.Target {
            let Updated=sqlx::query("UPDATE Phones SET State='Frozen',Changing=?,LeaseOwner=NULL,LeaseConnection=NULL,LeaseGeneration=NULL,LeaseUntil=NULL WHERE PrincipalId=? AND PhoneId=? AND Revision=? AND State IN ('Active','Frozen') AND (Changing IS NULL OR Changing=?) AND Outcome NOT IN ('Pending','Unknown') AND Control NOT IN ('Human','Review','Paused','Local')")
                .bind(Change.Request).bind(Owner).bind(Phone).bind(Rev as i64).bind(Change.Request).execute(&mut *Tx).await.map_err(Database)?;
            if Updated.rows_affected() != 1 {
                return Err(Busy());
            }
            (Phone.to_owned(), Rev + 1)
        } else {
            if Next.is_none() {
                return Err(Stale());
            }
            let Phone = Saved
                .as_ref()
                .map_or_else(|| Hash(&("PhoneResource", Id())), |R| R.get("PhoneId"));
            (Phone, 1)
        };
        if Saved.is_none()
            && sqlx::query("INSERT INTO PhoneChanges VALUES(?,?,?,?,?,NULL) ON CONFLICT DO NOTHING")
                .bind(Owner)
                .bind(Change.Request)
                .bind(Key)
                .bind(&Phone)
                .bind(Next.as_ref().map(Reservation))
                .execute(&mut *Tx)
                .await
                .map_err(Database)?
                .rows_affected()
                != 1
        {
            return Err(Stale());
        }
        Tx.commit().await.map_err(Database)?;
        Ok(Stage::Pending {
            Phone,
            Revision,
            Next,
        })
    }

    pub async fn FinishPhoneChange(
        &self,
        Owner: &str,
        Change: &Change<'_>,
        Phone: &str,
        Next: Option<&Endpoint>,
    ) -> Result<PhoneResource> {
        let mut Tx = BeginImmediate(&self.Pool).await.map_err(Database)?;
        let Row = sqlx::query(
            "SELECT * FROM PhoneChanges WHERE PrincipalId=? AND RequestId=? AND PhoneId=?",
        )
        .bind(Owner)
        .bind(Change.Request)
        .bind(Phone)
        .fetch_optional(&mut *Tx)
        .await
        .map_err(Database)?
        .ok_or_else(Stale)?;
        if Row.get::<&str, _>("Digest") != Hash(&(Change.Target, Change.Token)) {
            return Err(Stale());
        }
        if let Some(Text) = Row.get::<Option<&str>, _>("Result") {
            return Decode(Text);
        }
        let Revision = if let Some((Id, Rev)) = Change.Target {
            let New = Rev + u64::from(Next.is_some());
            if Phone!=Id || sqlx::query("UPDATE Phones SET Revision=?,State=?,Control='Unknown',Changing=NULL WHERE PrincipalId=? AND PhoneId=? AND Revision=? AND Changing=? AND State='Frozen' AND Outcome NOT IN ('Pending','Unknown')").bind(New as i64).bind(if Next.is_some() {"Active"} else {"Retired"}).bind(Owner).bind(Id).bind(Rev as i64).bind(Change.Request).execute(&mut *Tx).await.map_err(Database)?.rows_affected()!=1{return Err(Stale())}
            New
        } else {
            sqlx::query(
                "INSERT INTO Phones(PrincipalId,PhoneId,Revision,State) VALUES(?,?,1,'Active')",
            )
            .bind(Owner)
            .bind(Phone)
            .execute(&mut *Tx)
            .await
            .map_err(Database)?;
            1
        };
        if Row.get::<Option<String>, _>("Candidate") != Next.map(Reservation)
            || Next.is_some() != Change.Token.is_some()
        {
            return Err(Stale());
        }
        if let Some(E) = Next {
            if !Candidates(self, &mut Tx, Owner)
                .await?
                .iter()
                .any(|C| C.Device == E.Device && C.Report == E.Report)
            {
                return Err(Stale());
            }
            sqlx::query("INSERT INTO PhoneBindings VALUES(?,?,?,?,?,?,?,0)")
                .bind(Owner)
                .bind(Phone)
                .bind(Revision as i64)
                .bind(&E.Device)
                .bind(&E.Report.Registration)
                .bind(&E.Name)
                .bind(Encode(&E.Report)?)
                .execute(&mut *Tx)
                .await
                .map_err(Database)?;
        }
        let Result = Directory(&mut Tx, Owner, self)
            .await?
            .into_iter()
            .find(|R| R.Phone.PhoneId == Phone)
            .ok_or_else(Stale)?;
        sqlx::query("UPDATE PhoneChanges SET Result=? WHERE PrincipalId=? AND RequestId=?")
            .bind(Encode(&Result)?)
            .bind(Owner)
            .bind(Change.Request)
            .execute(&mut *Tx)
            .await
            .map_err(Database)?;
        Tx.commit().await.map_err(Database)?;
        Ok(Result)
    }

    pub async fn RecordControl(
        &self,
        Owner: &str,
        Phone: &str,
        Registration: &str,
        State: &str,
    ) -> Result<()> {
        let N=sqlx::query("UPDATE Phones SET Control=? WHERE PrincipalId=? AND PhoneId=? AND State='Active' AND EXISTS(SELECT 1 FROM PhoneBindings b WHERE b.PrincipalId=Phones.PrincipalId AND b.PhoneId=Phones.PhoneId AND b.Revision=Phones.Revision AND b.Registration=?)").bind(State).bind(Owner).bind(Phone).bind(Registration).execute(&self.Pool).await.map_err(Database)?;
        if N.rows_affected() == 1 {
            Ok(())
        } else {
            Err(Stale())
        }
    }

    /// A confirmed lease is scoped to this run, physical generation and connection.
    /// The node still has to hold the foreground lock before issuing any input.
    pub async fn ConfirmLease(&self, Owner: &str, Call: &PhoneDispatch) -> Result<()> {
        let Now = chrono::Utc::now().timestamp_millis();
        let N=sqlx::query("UPDATE Phones SET Control='Busy',LeaseOwner=?,LeaseConnection=?,LeaseGeneration=?,LeaseUntil=? WHERE PrincipalId=? AND PhoneId=? AND Revision=? AND State='Active' AND Outcome NOT IN ('Pending','Unknown') AND Control NOT IN ('Paused','Human','Review','Local') AND (LeaseOwner IS NULL OR LeaseOwner=? OR LeaseUntil<=? OR LeaseConnection!=?)
            AND COALESCE((SELECT Revision FROM ScreenConfigurations s WHERE s.PrincipalId=Phones.PrincipalId AND s.TargetId=Phones.PhoneId AND s.BindingRevision=Phones.Revision),0)=?")
            .bind(&Call.Owner).bind(&Call.ConnectionId).bind(Call.Generation.ok_or_else(Stale)? as i64).bind(Now+LimitPhoneLeaseSeconds as i64*1000)
            .bind(Owner).bind(&Call.PhoneId).bind(match Call.BindingRevision {Some(Explicit) => Explicit,
// The first binding revision is one.
 None => 1,} as i64).bind(&Call.Owner).bind(Now).bind(&Call.ConnectionId)
            .bind(Call.Screen.as_ref().map_or(0, |S|S.Revision as i64))
            .execute(&self.Pool).await.map_err(Database)?;
        if N.rows_affected() != 1 {
            return Err(Busy());
        }
        Ok(())
    }

    pub async fn ReleasePhoneLease(&self, Call: &PhoneDispatch) -> Result<()> {
        sqlx::query("UPDATE Phones SET Control='Ready',LeaseOwner=NULL,LeaseConnection=NULL,LeaseGeneration=NULL,LeaseUntil=NULL WHERE PhoneId=? AND LeaseOwner=? AND LeaseConnection=? AND LeaseGeneration=? AND State='Active' AND Control='Busy'")
            .bind(&Call.PhoneId).bind(&Call.Owner).bind(&Call.ConnectionId).bind(Call.Generation.map(|G|G as i64)).execute(&self.Pool).await.map_err(Database)?;
        Ok(())
    }

    pub async fn UnresolvedPhoneCall(
        &self,
        Owner: &str,
        Id: &str,
        Device: &str,
    ) -> Result<Option<(String, i64)>> {
        sqlx::query_as("SELECT Receipt,Revision FROM Phones JOIN PhoneBindings USING(PrincipalId,PhoneId,Revision) WHERE PrincipalId=? AND PhoneId=? AND DeviceId=? AND State='Active' AND Outcome IN ('Pending','Unknown') AND Receipt IS NOT NULL")
            .bind(Owner).bind(Id).bind(Device).fetch_optional(&self.Pool).await.map_err(Database)
    }

    pub async fn PhoneEffect(
        &self,
        Owner: &str,
        Phone: &str,
        Revision: u64,
        Receipt: &str,
        Outcome: &str,
    ) -> Result<()> {
        let N=sqlx::query("UPDATE Phones SET Outcome=?1,Receipt=?2 WHERE PrincipalId=?3 AND PhoneId=?4 AND Revision=?5 AND State='Active' AND ((?1='Pending' AND Outcome NOT IN ('Pending','Unknown')) OR (?1!='Pending' AND Receipt=?2 AND Outcome IN ('Pending','Unknown')))")
            .bind(Outcome).bind(Receipt).bind(Owner).bind(Phone).bind(Revision as i64).execute(&self.Pool).await.map_err(Database)?;
        if N.rows_affected() == 1 {
            Ok(())
        } else {
            Err(Busy())
        }
    }
}

pub struct Change<'a> {
    pub Request: &'a str,
    pub Target: Option<(&'a str, u64)>,
    pub Token: Option<&'a str>,
}
pub enum Stage {
    Done(PhoneResource),
    Pending {
        Phone: String,
        Revision: u64,
        Next: Option<Endpoint>,
    },
}

/// The entire report is replaced atomically, including removals. Reject
/// duplicate registrations even if the two records have different names.
pub(super) fn CheckPhones(Reports: &[PhoneReport]) -> Result<()> {
    if Reports.is_empty() || Reports.len() > LimitPhonesPerDevice as usize {
        return Err(Fault::New("Phone.Invalid", "Invalid phone count"));
    }
    let mut Seen = BTreeSet::new();
    for Report in Reports {
        ValidateDocument("PhoneReport", &json!(Report))
            .map_err(|_| Fault::New("Phone.Invalid", "Invalid phone report"))?;
        let mut Packages = BTreeSet::new();
        if !Seen.insert(&Report.Registration)
            || Report
                .Applications
                .iter()
                .any(|App| !Packages.insert(&App.Package))
        {
            return Err(Fault::New(
                "Phone.Duplicate",
                "Duplicate phone registration or package",
            ));
        }
    }
    Ok(())
}
