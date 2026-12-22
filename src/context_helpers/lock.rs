use crate::Result;

use crate::{
    state::{Domain, Service},
    HAClient, Target,
};

impl HAClient {
    // --- Lock Domain Helpers ---

    pub async fn lock(&self, target: impl Into<Target>, code: Option<&str>) -> Result<()> {
        self.call_coded_service(Domain::Lock, target, Service::Lock, code).await
    }

    pub async fn unlock(&self, target: impl Into<Target>, code: Option<&str>) -> Result<()> {
        self.call_coded_service(Domain::Lock, target, Service::Unlock, code).await
    }
}
