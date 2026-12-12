use crate::*;
pub struct Runtime {
    pub Model: Arc<dyn LanguageModel>,
    pub Tools: Arc<dyn ToolHost>,
    pub Hooks: Arc<dyn Hooks::HookHost>,
}
impl Runtime {
    pub async fn Within<T>(
        &self,
        Context: &SessionContext,
        Deadline: tokio::time::Instant,
        Future: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(Deadline) => {
                Context.Control.Cancel.cancel();
                Err(Fault::New("Budget.Timeout", "Run exceeded its time budget"))
            },
            Result = Future => Result,
        }
    }
}
