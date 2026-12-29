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

//! Refuses an Oracle client installation that makes `OCIEnvNlsCreate` fail, which ends in a crash of the whole process
//! and not in an error. It runs before the library is loaded, so no OCI call has happened yet.
//!
//! What counts as broken was measured on 19c, not read from documentation. A flat Instant Client without its data
//! library fails, and so does a database home without `ORACLE_HOME` or without `nls/data` or `oracore/zoneinfo`. A
//! missing `rdbms/mesg/oraus.msb` only makes error texts unreadable, so it is not refused. A layout that was never seen
//! failing passes, because a check that refuses a working installation is worse than none.

use std::path::{Path, PathBuf};

use crate::stream::SetupError;

use super::loader::is_loadable;

const ORACLE_HOME_VARIABLE: &str = "ORACLE_HOME";
/// The data library of an Instant Client. With it reachable, `ORACLE_HOME` plays no part. The first belongs to Basic,
/// whose removal was measured to crash. The second belongs to Basic Light and was not measured.
const DATA_LIBRARIES: [&str; 2] = ["libociei.so", "libociicus.so"];
/// Entries that a database home or client home needs under `ORACLE_HOME` when the client has no data library, with their
/// type. Removing either `.nlb` file was measured to kill the process, and the other `.nlb` files were not tried, so
/// only these two are required.
const ORACLE_HOME_ENTRIES: [(&str, EntryKind); 3] = [
    ("nls/data/lx00001.nlb", EntryKind::File),
    ("nls/data/lx20001.nlb", EntryKind::File),
    ("oracore/zoneinfo", EntryKind::Directory),
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum EntryKind {
    File,
    Directory,
}

impl EntryKind {
    fn is_at(self, path: &Path) -> bool {
        match self {
            Self::File => path.is_file(),
            Self::Directory => path.is_dir(),
        }
    }
}

/// Checks the client that `oci_library_path` names, with `ORACLE_HOME` from the environment. Without a configured path
/// the platform loader picks the library and its directory is unknown, so nothing is checked. The measurements are of
/// Linux, so nothing is checked elsewhere.
pub fn check_configured_client(oci_library_path: Option<&str>) -> Result<(), SetupError> {
    let Some(library) = oci_library_path.filter(|_| cfg!(target_os = "linux")) else {
        return Ok(());
    };
    let oracle_home = std::env::var_os(ORACLE_HOME_VARIABLE)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from);
    check_client_install(Path::new(library), oracle_home.as_deref(), is_loadable)
}

/// `library` is the configured path of the client library and `oracle_home` the value of `ORACLE_HOME`. The data
/// library counts as present when `loadable` loads it by name. The client finds it that way, through the loader
/// (`LD_LIBRARY_PATH` or the loader cache), and the client library has no `RUNPATH` that would point it to its own
/// directory, so a data library next to it that the loader does not find is not found by the client either. A library
/// that does not exist, or a path without a directory, is left to the loader, which names the problem better.
fn check_client_install(
    library: &Path,
    oracle_home: Option<&Path>,
    loadable: impl Fn(&str) -> bool,
) -> Result<(), SetupError> {
    if library
        .parent()
        .is_none_or(|directory| directory.as_os_str().is_empty())
        || !library.is_file()
        || DATA_LIBRARIES.iter().copied().any(loadable)
    {
        return Ok(());
    }
    let Some(home) = oracle_home else {
        return Err(SetupError::ClientWithoutData {
            library: library.display().to_string(),
        });
    };
    ORACLE_HOME_ENTRIES
        .iter()
        .find(|(entry, kind)| !kind.is_at(&home.join(entry)))
        .map_or(Ok(()), |(missing, _)| {
            Err(SetupError::OracleHomeIncomplete {
                home: home.display().to_string(),
                missing,
            })
        })
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    const NOT_LOADABLE: fn(&str) -> bool = |_| false;

    struct Layout(PathBuf);

    impl Layout {
        fn new(name: &str) -> Self {
            let root = std::env::temp_dir()
                .join(format!("iggy-oracle-install-{}-{name}", std::process::id()));
            drop(fs::remove_dir_all(&root));
            fs::create_dir_all(&root).expect("create the layout");
            Self(root)
        }

        fn file(&self, relative: &str) -> PathBuf {
            let path = self.0.join(relative);
            fs::create_dir_all(path.parent().expect("parent")).expect("create the directory");
            fs::write(&path, b"").expect("create the file");
            path
        }

        fn directory(&self, relative: &str) {
            fs::create_dir_all(self.0.join(relative)).expect("create the directory");
        }

        fn entry(&self, relative: &str, kind: EntryKind) {
            match kind {
                EntryKind::File => drop(self.file(relative)),
                EntryKind::Directory => self.directory(relative),
            }
        }

        fn complete_home(&self) {
            for (entry, kind) in ORACLE_HOME_ENTRIES {
                self.entry(entry, kind);
            }
        }
    }

    impl Drop for Layout {
        fn drop(&mut self) {
            drop(fs::remove_dir_all(&self.0));
        }
    }

    #[test]
    fn given_an_install_that_can_create_its_environment_when_checking_should_pass() {
        for data_library in DATA_LIBRARIES {
            let layout = Layout::new(&format!("flat-{data_library}"));
            let library = layout.file("libclntsh.so");
            assert_eq!(
                check_client_install(&library, None, |name| name == data_library),
                Ok(()),
                "{data_library} that the loader finds"
            );
            assert_eq!(
                check_client_install(&library, Some(Path::new("/nonexistent")), |name| name
                    == data_library),
                Ok(()),
                "{data_library} with a broken ORACLE_HOME"
            );
        }

        let home = Layout::new("home-complete");
        let library = home.file("lib/libclntsh.so");
        home.complete_home();
        assert_eq!(
            check_client_install(&library, Some(&home.0), NOT_LOADABLE),
            Ok(()),
            "a complete ORACLE_HOME"
        );
    }

    #[test]
    fn given_no_data_library_that_the_loader_finds_when_checking_should_name_the_library() {
        let layout = Layout::new("flat-outside-the-loader-path");
        let library = layout.file("libclntsh.so");
        let data_library = layout.file(DATA_LIBRARIES[0]);
        let error = check_client_install(&library, None, |name| Path::new(name) == data_library)
            .unwrap_err();
        assert_eq!(
            error,
            SetupError::ClientWithoutData {
                library: library.display().to_string()
            },
            "a sibling that the loader does not find is not enough"
        );
        assert!(error.to_string().contains("libociei.so"));
        assert!(error.to_string().contains("ORACLE_HOME"));
    }

    #[test]
    fn given_an_oracle_home_missing_an_entry_or_with_the_wrong_type_when_checking_should_name_it() {
        for (missing, kind) in ORACLE_HOME_ENTRIES {
            let layout = Layout::new(&format!("home-without-{}", missing.replace('/', "-")));
            let library = layout.file("lib/libclntsh.so");
            layout.complete_home();
            let entry = layout.0.join(missing);
            let expected = Err(SetupError::OracleHomeIncomplete {
                home: layout.0.display().to_string(),
                missing,
            });

            match kind {
                EntryKind::File => fs::remove_file(&entry).expect("remove the entry"),
                EntryKind::Directory => fs::remove_dir(&entry).expect("remove the entry"),
            }
            let error = check_client_install(&library, Some(&layout.0), NOT_LOADABLE);
            assert_eq!(error, expected, "{missing} missing");
            assert!(error.unwrap_err().to_string().contains(missing));

            layout.entry(
                missing,
                match kind {
                    EntryKind::File => EntryKind::Directory,
                    EntryKind::Directory => EntryKind::File,
                },
            );
            assert_eq!(
                check_client_install(&library, Some(&layout.0), NOT_LOADABLE),
                expected,
                "{missing} with the other type"
            );
        }
    }

    #[test]
    fn given_a_missing_library_or_a_bare_name_when_checking_should_leave_it_to_the_loader() {
        let layout = Layout::new("missing-library");
        for library in [layout.0.join("libclntsh.so"), PathBuf::from("libclntsh.so")] {
            assert_eq!(
                check_client_install(&library, None, NOT_LOADABLE),
                Ok(()),
                "{library:?}"
            );
        }
    }
}
