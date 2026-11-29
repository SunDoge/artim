use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest as _, Sha256};
use snafu::Snafu;
use std::{fmt, str::FromStr};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Algorithm {
    Sha256,
    Blake3,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Digest {
    algorithm: Algorithm,
    bytes: [u8; 32],
}

#[derive(Debug, Snafu)]
pub enum ParseDigestError {
    #[snafu(display("invalid {algorithm:?} digest {value:?}"))]
    Invalid { algorithm: Algorithm, value: String },
    #[snafu(display("unsupported or missing digest algorithm in {value:?}"))]
    UnsupportedAlgorithm { value: String },
}

pub fn sha256(bytes: &[u8]) -> Digest {
    Digest {
        algorithm: Algorithm::Sha256,
        bytes: Sha256::digest(bytes).into(),
    }
}

pub fn blake3(bytes: &[u8]) -> Digest {
    Digest {
        algorithm: Algorithm::Blake3,
        bytes: *blake3::hash(bytes).as_bytes(),
    }
}

enum State {
    Blake3(Box<blake3::Hasher>),
    Sha256(Sha256),
}

/// Incremental digest of persisted bytes.
pub struct Hasher(State);

impl Hasher {
    pub fn new(algorithm: Algorithm) -> Self {
        Self(match algorithm {
            Algorithm::Blake3 => State::Blake3(Box::new(blake3::Hasher::new())),
            Algorithm::Sha256 => State::Sha256(Sha256::new()),
        })
    }

    pub fn update(&mut self, bytes: &[u8]) {
        match &mut self.0 {
            State::Blake3(state) => {
                state.update(bytes);
            }
            State::Sha256(state) => state.update(bytes),
        }
    }

    pub fn finish(self) -> Digest {
        match self.0 {
            State::Blake3(state) => Digest {
                algorithm: Algorithm::Blake3,
                bytes: *state.finalize().as_bytes(),
            },
            State::Sha256(state) => Digest {
                algorithm: Algorithm::Sha256,
                bytes: state.finalize().into(),
            },
        }
    }
}

impl Digest {
    pub fn algorithm(&self) -> Algorithm {
        self.algorithm
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.bytes
    }

    pub fn tagged(&self) -> String {
        format!("{}:{self}", self.algorithm.name())
    }

    pub fn path(&self) -> String {
        format!("{}/{self}", self.algorithm.name())
    }

    pub fn parse_hex(algorithm: Algorithm, value: &str) -> Result<Self, ParseDigestError> {
        let decoded = hex::decode(value).map_err(|_| ParseDigestError::Invalid {
            algorithm,
            value: value.into(),
        })?;
        let bytes = decoded.try_into().map_err(|_| ParseDigestError::Invalid {
            algorithm,
            value: value.into(),
        })?;
        Ok(Self { algorithm, bytes })
    }

    pub fn matches(&self, bytes: &[u8]) -> bool {
        match self.algorithm {
            Algorithm::Sha256 => sha256(bytes) == *self,
            Algorithm::Blake3 => blake3(bytes) == *self,
        }
    }
}

impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", hex::encode(self.bytes))
    }
}

impl Algorithm {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Sha256 => "sha256",
            Self::Blake3 => "blake3",
        }
    }
}

impl FromStr for Digest {
    type Err = ParseDigestError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (algorithm, hex) = value.split_once(':').unwrap_or(("", value));
        let algorithm = match algorithm {
            "sha256" => Algorithm::Sha256,
            "blake3" => Algorithm::Blake3,
            _ => return UnsupportedAlgorithmSnafu { value }.fail(),
        };
        Self::parse_hex(algorithm, hex)
    }
}

impl Serialize for Digest {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.tagged())
    }
}

impl<'de> Deserialize<'de> for Digest {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}
