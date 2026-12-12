// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use curvine_io::{IOError, IOResult};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// RPC network transport selected by server configuration.
///
/// Tokio is the production baseline. Compio is an opt-in Linux backend and is
/// compiled only when the `compio-net` feature is enabled.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NetworkBackend {
    #[default]
    Tokio,
    Compio,
}

impl NetworkBackend {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Tokio => "tokio",
            Self::Compio => "compio",
        }
    }

    pub const fn compiled(self) -> bool {
        match self {
            Self::Tokio => true,
            Self::Compio => cfg!(all(feature = "compio-net", target_os = "linux")),
        }
    }

    pub fn validate(self) -> IOResult<Self> {
        if self.compiled() {
            Ok(self)
        } else {
            Err(IOError::create(
                "Compio network backend requires Linux and the compio-net feature",
            ))
        }
    }
}

impl fmt::Display for NetworkBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for NetworkBackend {
    type Err = IOError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "tokio" => Ok(Self::Tokio),
            "compio" => Ok(Self::Compio),
            _ => Err(IOError::create(format!(
                "unknown network backend {value:?}; expected tokio or compio"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::NetworkBackend;

    #[test]
    fn names_and_serde_round_trip() {
        for backend in [NetworkBackend::Tokio, NetworkBackend::Compio] {
            assert_eq!(backend.as_str().parse::<NetworkBackend>().unwrap(), backend);
            assert_eq!(
                serde_json::from_str::<NetworkBackend>(&format!("\"{}\"", backend)).unwrap(),
                backend
            );
        }
        assert!("reactor".parse::<NetworkBackend>().is_err());
    }

    #[test]
    fn unavailable_compio_fails_before_io() {
        assert_eq!(
            NetworkBackend::Compio.validate().is_ok(),
            cfg!(all(feature = "compio-net", target_os = "linux"))
        );
    }
}
