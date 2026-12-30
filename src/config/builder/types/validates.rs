use crate::config::{AgentConfigFile, BatchingSection};
use config::ConfigError;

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
