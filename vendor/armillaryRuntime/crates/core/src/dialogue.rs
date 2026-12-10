//! The tools a person answers: questions, and the plan of the work. A call
//! waits as an approval request that neither `approveAll` nor a permission
//! rule decides; its decision carries the answers.

/// Asks the person questions.
pub const ASK: &str = "AskUserQuestion";
/// Asks to plan before anything is changed.
pub const ENTER_PLAN: &str = "EnterPlanMode";
/// Presents the plan.
pub const EXIT_PLAN: &str = "ExitPlanMode";
pub const TOOLS: [&str; 3] = [ASK, ENTER_PLAN, EXIT_PLAN];

/// Whether only a person decides a call of `tool`.
pub fn personal(tool: &str) -> bool {
    TOOLS.contains(&tool)
}

/// What the model reads while its Session plans.
pub const PLANNING: &str = "Plan mode is on: study the work with the reading tools, then present the plan with ExitPlanMode. Changes and commands are refused until the operator approves the plan.";
