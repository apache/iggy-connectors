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

use serde::{Deserialize, Serialize};
use std::fmt;

const LSN_LENGTH: usize = 10;

/// A `binary(10)` log sequence number or seqval. Derived `Ord` compares bytes big-endian, as SQL Server does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Lsn([u8; LSN_LENGTH]);

impl Lsn {
    pub(crate) const ZERO: Self = Self([0; LSN_LENGTH]);
    pub(crate) const MAX: Self = Self([0xFF; LSN_LENGTH]);

    pub(crate) const fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub(crate) fn is_zero(&self) -> bool {
        self == &Self::ZERO
    }

    /// The LSN right after this one, as `sys.fn_cdc_increment_lsn` gives it: greater, with no
    /// LSN in between. The highest LSN stays as it is.
    pub(crate) fn next(self) -> Self {
        let mut bytes = self.0;
        for byte in bytes.iter_mut().rev() {
            let (incremented, carried) = byte.overflowing_add(1);
            *byte = incremented;
            if !carried {
                return Self(bytes);
            }
        }
        Self::MAX
    }
}

/// A value read as an LSN did not have 10 bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidLsnLength(pub(crate) usize);

impl fmt::Display for InvalidLsnLength {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "expected {LSN_LENGTH} bytes, got {}", self.0)
    }
}

impl std::error::Error for InvalidLsnLength {}

impl TryFrom<&[u8]> for Lsn {
    type Error = InvalidLsnLength;

    fn try_from(bytes: &[u8]) -> Result<Self, Self::Error> {
        let bytes: [u8; LSN_LENGTH] = bytes
            .try_into()
            .map_err(|_| InvalidLsnLength(bytes.len()))?;
        Ok(Self(bytes))
    }
}

impl fmt::Display for Lsn {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("0x")?;
        for byte in self.0 {
            write!(formatter, "{byte:02X}")?;
        }
        Ok(())
    }
}

/// Position of one change. Derived `Ord` gives commit order across tables, and inside a transaction
/// the `__$command_id` order, which is the order of the change table's clustered index. Sequential
/// replay needs it: a deferred update logs its deletes and inserts interleaved by `__$seqval`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Position {
    pub(crate) start_lsn: Lsn,
    pub(crate) command_id: i32,
    pub(crate) seqval: Lsn,
}

impl Position {
    pub(crate) const fn new(start_lsn: Lsn, command_id: i32, seqval: Lsn) -> Self {
        Self {
            start_lsn,
            command_id,
            seqval,
        }
    }

    /// Before every change of the transaction at `start_lsn`. Command ids start at 1.
    pub(crate) const fn start_of(start_lsn: Lsn) -> Self {
        Self::new(start_lsn, 0, Lsn::ZERO)
    }

    /// After every change of the transaction at `start_lsn`.
    pub(crate) const fn end_of(start_lsn: Lsn) -> Self {
        Self::new(start_lsn, i32::MAX, Lsn::MAX)
    }

    /// The lowest start LSN a change after this position can have. Inside a transaction that is
    /// its own LSN, as more of its changes can follow. After a whole transaction it is the next
    /// LSN, so a change table that starts right there has lost nothing.
    pub(crate) fn next_lsn(self) -> Lsn {
        if self == Self::end_of(self.start_lsn) {
            self.start_lsn.next()
        } else {
            self.start_lsn
        }
    }
}

impl fmt::Display for Position {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "start_lsn {} command_id {} seqval {}",
            self.start_lsn, self.command_id, self.seqval
        )
    }
}

#[cfg(test)]
pub mod test_support {
    use super::{LSN_LENGTH, Lsn, Position};

    /// An LSN whose last byte is `value`.
    pub fn lsn(value: u8) -> Lsn {
        let mut bytes = [0u8; LSN_LENGTH];
        bytes[LSN_LENGTH - 1] = value;
        Lsn(bytes)
    }

    pub fn position(start_lsn: u8, command_id: i32, seqval: u8) -> Position {
        Position::new(lsn(start_lsn), command_id, lsn(seqval))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lsn(bytes: [u8; LSN_LENGTH]) -> Lsn {
        Lsn(bytes)
    }

    #[test]
    fn given_lsn_should_display_as_uppercase_hex() {
        let value = lsn([0x00, 0x00, 0x00, 0x2C, 0x00, 0x00, 0x02, 0x40, 0x00, 0xAB]);

        assert_eq!(value.to_string(), "0x0000002C0000024000AB");
    }

    #[test]
    fn given_wrong_length_should_reject_lsn() {
        assert_eq!(Lsn::try_from([0u8; 9].as_slice()), Err(InvalidLsnLength(9)));
        assert!(Lsn::try_from([0u8; 10].as_slice()).is_ok());
    }

    #[test]
    fn given_bytes_should_compare_big_endian() {
        let mut higher = [0u8; LSN_LENGTH];
        higher[3] = 1;
        let mut lower = [0u8; LSN_LENGTH];
        lower[9] = 0xFF;

        assert!(lsn(higher) > lsn(lower));
        assert!(Lsn::ZERO < Lsn::MAX);
        assert!(Lsn::ZERO.is_zero());
    }

    #[test]
    fn given_lsn_should_give_the_next_one_with_carry() {
        assert_eq!(test_support::lsn(5).next(), test_support::lsn(6));
        let mut low_bytes_full = [0u8; LSN_LENGTH];
        low_bytes_full[8] = 0xFF;
        low_bytes_full[9] = 0xFF;
        let mut carried = [0u8; LSN_LENGTH];
        carried[7] = 1;
        assert_eq!(lsn(low_bytes_full).next(), lsn(carried));
        assert_eq!(Lsn::MAX.next(), Lsn::MAX);
        assert!(test_support::lsn(5) < test_support::lsn(5).next());
    }

    #[test]
    fn given_position_should_need_its_own_lsn_until_the_transaction_is_complete() {
        assert_eq!(
            test_support::position(5, 2, 2).next_lsn(),
            test_support::lsn(5)
        );
        assert_eq!(
            Position::start_of(test_support::lsn(5)).next_lsn(),
            test_support::lsn(5)
        );
        assert_eq!(
            Position::end_of(test_support::lsn(5)).next_lsn(),
            test_support::lsn(6)
        );
    }

    #[test]
    fn given_interleaved_transactions_should_order_by_start_lsn_before_command_id() {
        // The transaction that started first commits second: higher start LSN, lower seqval.
        let committed_second = Position::new(
            lsn([0, 0, 0, 0x2C, 0, 0, 0x02, 0x58, 0, 0x03]),
            1,
            lsn([0, 0, 0, 0x2C, 0, 0, 0x02, 0x40, 0, 0x02]),
        );
        let committed_first = Position::new(
            lsn([0, 0, 0, 0x2C, 0, 0, 0x02, 0x50, 0, 0x03]),
            9,
            lsn([0, 0, 0, 0x2C, 0, 0, 0x02, 0x48, 0, 0x02]),
        );

        assert!(committed_first < committed_second);
    }

    #[test]
    fn given_lower_command_id_and_higher_seqval_should_sort_first() {
        // A deferred update: the second delete has a higher seqval than the first insert.
        let second_delete = test_support::position(5, 2, 4);
        let first_insert = test_support::position(5, 3, 3);

        assert!(second_delete < first_insert);
    }

    #[test]
    fn given_same_seqval_should_order_by_command_id() {
        assert!(test_support::position(5, 1, 3) < test_support::position(5, 3, 3));
    }

    #[test]
    fn given_end_of_lsn_should_sort_after_every_change_at_it() {
        let end = Position::end_of(test_support::lsn(5));

        assert!(test_support::position(5, i32::MAX - 1, 0xFF) < end);
        assert!(end < Position::start_of(test_support::lsn(6)));
        assert!(Position::start_of(test_support::lsn(5)) < test_support::position(5, 1, 1));
    }
}
