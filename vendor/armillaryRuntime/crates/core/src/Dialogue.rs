//! The tools a person answers: questions, and the plan of the work. A call
//! waits as an approval request that neither `approveAll` nor a permission
//! rule decides; its decision carries the answers.

/// Asks the person questions.
pub const Ask: &str = "AskUserQuestion";
/// Asks to plan before anything is changed.
pub const EnterPlan: &str = "EnterPlanMode";
/// Presents the plan.
pub const ExitPlan: &str = "ExitPlanMode";
pub const Tools: [&str; 3] = [Ask, EnterPlan, ExitPlan];

/// Whether only a person decides a call of `tool`.
pub fn Personal(Tool: &str) -> bool {
    Tools.contains(&Tool)
}

/// What the model reads while its Session plans.
pub const Planning: &str = "Plan mode is on: study the work with the reading tools, then present the plan with ExitPlanMode. Changes and commands are refused until the operator approves the plan.";
