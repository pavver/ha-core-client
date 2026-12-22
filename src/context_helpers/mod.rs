pub mod alarm;
pub mod climate;
pub mod cover;
pub mod homeassistant;
pub mod input;
pub mod lock;

use serde_json::json;

use crate::state::{Domain, Service};
use crate::{HAClient, Result, Target};

impl HAClient {
    /// Calls a domain service that optionally accepts an authorization `code`.
    pub(super) async fn call_coded_service(
        &self,
        domain: Domain,
        target: impl Into<Target>,
        service: Service,
        code: Option<&str>,
    ) -> Result<()> {
        let service_data = code.map(|c| json!({ "code": c }));
        self.call_service(domain, service, target, service_data).await
    }
}
