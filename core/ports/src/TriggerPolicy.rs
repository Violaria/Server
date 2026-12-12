use crate::*;
pub fn NotExpired(Definition: &TriggerDefinition, Now: u64) -> Result<()> {
    if Definition.ExpiresAtUnixMs != 0 && Now >= Definition.ExpiresAtUnixMs {
        return Err(Fault::New(
            "Trigger.Expired",
            "Trigger expiration has passed",
        ));
    }
    Ok(())
}
pub fn Next(Definition: &TriggerDefinition, After: u64) -> Result<Option<(u64, u64)>> {
    let TriggerSchedule::Cron(Schedule) = &Definition.Schedule else {
        return Ok(None);
    };
    let Nominal = Calendar::Next(
        &Schedule.Expression,
        &Schedule.Timezone,
        &Schedule.Fold,
        After,
    )?;
    Nominal
        .map(|Nominal| {
            Ok((
                Nominal,
                Calendar::DueAt(&Definition.Id, Nominal, Schedule.JitterSeconds)?,
            ))
        })
        .transpose()
}
