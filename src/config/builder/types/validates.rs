use crate::config::{AgentConfigFile, BatchingSection};
use config::ConfigError;
use crate::config::builder::types::{SectionPushModel, CommonMetricSetting};

pub trait ValidateConfig {
    /// # Errors
    ///
    /// Returns an [`config::ConfigError`] if the conditions in the `validate`
    /// function implementation are not met
    fn validate(&self) -> Result<(), ConfigError>;
}

impl ValidateConfig for AgentConfigFile {
    fn validate(&self) -> Result<(), ConfigError> {
        self.server.push.batching.validate()?;
        self.server.push.validate()?;

        Ok(())
    }
}

impl ValidateConfig for BatchingSection {
    fn validate(&self) -> Result<(), ConfigError> {
        if self.enabled && self.size == 0 {
            return Err(ConfigError::Message(
                "Batch size cannot be lower or equal zero".into(),
            ));
        }

        Ok(())
    }
}

impl ValidateConfig for SectionPushModel {
    fn validate(&self) -> Result<(), ConfigError> {
        if self.send_interval == 0 {
            return Err(ConfigError::Message(
                "Send interval cannot be lower or equal zero".into(),
            ))
        }
        if self.retries_connection == Some(0) {
            return Err(ConfigError::Message(
                "Retries connection cannot be equal zero".into(),
            ))
        }

        Ok(())
    }
}

impl ValidateConfig for CommonMetricSetting {
    fn validate(&self) -> Result<(), ConfigError> {
        if self.override_interval == Some(0) {
            return Err(ConfigError::Message(
                "Override interval cannot be equal zero".into(),
            ))
        }
        if self.override_retries_connection == Some(0) {
            return Err(ConfigError::Message(
                "Override retries connection cannot be equal zero".into(),
            ))
        }

       Ok(())
    }
}

