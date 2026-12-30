// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

/// Resolved server timestamp precision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServerPrecision {
    Millisecond,
    Microsecond,
    Nanosecond,
}

impl ServerPrecision {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Millisecond => "ms",
            Self::Microsecond => "us",
            Self::Nanosecond => "ns",
        }
    }

    pub(crate) fn from_variable(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "ms" | "millisecond" | "milliseconds" => Some(Self::Millisecond),
            "us" | "microsecond" | "microseconds" => Some(Self::Microsecond),
            "ns" | "nanosecond" | "nanoseconds" => Some(Self::Nanosecond),
            _ => None,
        }
    }

    pub(crate) fn from_numeric_ticks(value: i64, now_ms: i64) -> Self {
        let magnitude = value.unsigned_abs();
        let now = now_ms.unsigned_abs().max(1);
        if magnitude <= now.saturating_mul(100) {
            Self::Millisecond
        } else if magnitude <= now.saturating_mul(100_000) {
            Self::Microsecond
        } else {
            Self::Nanosecond
        }
    }

    pub(crate) fn to_ticks(self, microseconds: u64) -> Result<i64, String> {
        let ticks = match self {
            Self::Millisecond => {
                i64::try_from(microseconds / 1_000).map_err(|_| out_of_range(microseconds))?
            }
            Self::Microsecond => {
                i64::try_from(microseconds).map_err(|_| out_of_range(microseconds))?
            }
            Self::Nanosecond => {
                let nanoseconds = microseconds
                    .checked_mul(1_000)
                    .ok_or_else(|| out_of_range(microseconds))?;
                i64::try_from(nanoseconds).map_err(|_| out_of_range(microseconds))?
            }
        };
        Ok(ticks)
    }
}

fn out_of_range(microseconds: u64) -> String {
    format!("timestamp {microseconds} microseconds is out of range for IoTDB")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_variable_values_when_parsed_should_accept_long_names() {
        assert_eq!(
            ServerPrecision::from_variable("millisecond"),
            Some(ServerPrecision::Millisecond)
        );
        assert_eq!(
            ServerPrecision::from_variable(" Microseconds "),
            Some(ServerPrecision::Microsecond)
        );
        assert_eq!(
            ServerPrecision::from_variable("ns"),
            Some(ServerPrecision::Nanosecond)
        );
        assert_eq!(ServerPrecision::from_variable("seconds"), None);
    }

    #[test]
    fn given_numeric_clock_when_classified_should_match_its_magnitude() {
        let now_ms = 1_700_000_000_000;
        assert_eq!(
            ServerPrecision::from_numeric_ticks(now_ms, now_ms),
            ServerPrecision::Millisecond
        );
        assert_eq!(
            ServerPrecision::from_numeric_ticks(now_ms * 1_000, now_ms),
            ServerPrecision::Microsecond
        );
        assert_eq!(
            ServerPrecision::from_numeric_ticks(now_ms * 1_000_000, now_ms),
            ServerPrecision::Nanosecond
        );
    }

    #[test]
    fn given_iggy_microseconds_when_converted_should_match_server_precision() {
        let microseconds = 1_700_000_000_123_456;
        assert_eq!(
            ServerPrecision::Millisecond
                .to_ticks(microseconds)
                .expect("fits"),
            1_700_000_000_123
        );
        assert_eq!(
            ServerPrecision::Microsecond
                .to_ticks(microseconds)
                .expect("fits"),
            1_700_000_000_123_456
        );
        assert_eq!(
            ServerPrecision::Nanosecond
                .to_ticks(microseconds)
                .expect("fits"),
            1_700_000_000_123_456_000
        );
    }

    #[test]
    fn given_overflow_when_converted_should_fail() {
        assert!(ServerPrecision::Microsecond.to_ticks(u64::MAX).is_err());
        assert!(ServerPrecision::Nanosecond.to_ticks(u64::MAX).is_err());
    }
}
