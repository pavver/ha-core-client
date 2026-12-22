use crate::Result;

use crate::{
    state::{Domain, Service},
    HAClient, Target,
};

impl HAClient {
    // --- Alarm Control Panel Domain Helpers ---

    pub async fn alarm_disarm(&self, target: impl Into<Target>, code: Option<&str>) -> Result<()> {
        self.call_coded_service(Domain::AlarmControlPanel, target, Service::AlarmDisarm, code)
            .await
    }

    pub async fn alarm_arm_home(&self, target: impl Into<Target>, code: Option<&str>) -> Result<()> {
        self.call_coded_service(Domain::AlarmControlPanel, target, Service::AlarmArmHome, code)
            .await
    }

    pub async fn alarm_arm_away(&self, target: impl Into<Target>, code: Option<&str>) -> Result<()> {
        self.call_coded_service(Domain::AlarmControlPanel, target, Service::AlarmArmAway, code)
            .await
    }

    pub async fn alarm_arm_night(&self, target: impl Into<Target>, code: Option<&str>) -> Result<()> {
        self.call_coded_service(Domain::AlarmControlPanel, target, Service::AlarmArmNight, code)
            .await
    }

    pub async fn alarm_arm_vacation(&self, target: impl Into<Target>, code: Option<&str>) -> Result<()> {
        self.call_coded_service(Domain::AlarmControlPanel, target, Service::AlarmArmVacation, code)
            .await
    }
}
