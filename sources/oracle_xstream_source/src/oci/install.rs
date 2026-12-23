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

#![expect(
    unsafe_code,
    reason = "OCI handles and Instant Client symbols are raw pointers and foreign functions"
)]

//! Refuses an Oracle client installation that makes `OCIEnvNlsCreate` fail, which ends in a crash of the whole process
//! and not in an error. It runs before the library is loaded, so no OCI call has happened yet.
//!
//! What counts as broken was measured on 19c, not read from documentation. A flat Instant Client without its data
//! library fails, and so does a database home without `ORACLE_HOME` or without `nls/data` or `oracore/zoneinfo`. A
//! missing `rdbms/mesg/oraus.msb` only makes error texts unreadable, so it is not refused. A layout that was never seen
//! failing passes, because a check that refuses a working installation is worse than none.

use std::path::{Path, PathBuf};

use libloading::Library;

use crate::stream::SetupError;

const ORACLE_HOME_VARIABLE: &str = "ORACLE_HOME";
/// The data library of an Instant Client. With it reachable, `ORACLE_HOME` plays no part. The first belongs to Basic,
/// whose removal was measured to crash. The second belongs to Basic Light and was not measured.
const DATA_LIBRARIES: [&str; 2] = ["libociei.so", "libociicus.so"];
/// Entries that a database home or client home needs under `ORACLE_HOME` when the client has no data library. Removing
/// either `.nlb` file was measured to kill the process, and the other `.nlb` files were not tried, so only these two
/// are required.
const ORACLE_HOME_ENTRIES: [&str; 3] = [
    "nls/data/lx00001.nlb",
    "nls/data/lx20001.nlb",
    "oracore/zoneinfo",
];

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
    check_client_install(Path::new(library), oracle_home.as_deref(), loadable_by_name)
}

/// The client finds its data library by name through the loader (`LD_LIBRARY_PATH` or the loader cache), and the
/// client library has no `RUNPATH` that would point it to its own directory, so loading by name is the same lookup.
fn loadable_by_name(name: &str) -> bool {
    // SAFETY: this is the library that the client itself loads on its first call, so loading it earlier adds no
    // code that would not run anyway. Its initializers were not inspected.
    unsafe { Library::new(name) }.is_ok()
}

/// `library` is the configured path of the client library and `oracle_home` the value of `ORACLE_HOME`. The data
/// library counts as present when it sits next to the library, next to the library that a link resolves to, or when
/// `loadable_by_name` finds it. A library that does not exist, or a path without a directory, is left to the loader,
/// which names the problem better.
fn check_client_install(
    library: &Path,
    oracle_home: Option<&Path>,
    loadable_by_name: impl Fn(&str) -> bool,
) -> Result<(), SetupError> {
    let Some(directory) = library.parent().filter(|path| !path.as_os_str().is_empty()) else {
        return Ok(());
    };
    if !library.is_file() {
        return Ok(());
    }
    let resolved = library.canonicalize().ok();
    let directories = [Some(directory), resolved.as_deref().and_then(Path::parent)];
    let has_data_library = DATA_LIBRARIES.iter().any(|name| {
        directories
            .iter()
            .flatten()
            .any(|candidate| candidate.join(name).is_file())
            || loadable_by_name(name)
    });
    if has_data_library {
        return Ok(());
    }
    let Some(home) = oracle_home else {
        return Err(SetupError::ClientWithoutData {
            library: library.display().to_string(),
        });
    };
    ORACLE_HOME_ENTRIES
        .iter()
        .find(|entry| !home.join(entry).exists())
        .map_or(Ok(()), |missing| {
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
    }

    impl Drop for Layout {
        fn drop(&mut self) {
            drop(fs::remove_dir_all(&self.0));
        }
    }

    fn complete_home(layout: &Layout) {
        for entry in ORACLE_HOME_ENTRIES.iter().filter(|entry| {
            Path::new(entry)
                .extension()
                .is_some_and(|extension| extension.eq_ignore_ascii_case("nlb"))
        }) {
            let _: PathBuf = layout.file(entry);
        }
        layout.directory("oracore/zoneinfo");
    }

    #[test]
    fn given_instant_client_with_a_data_library_when_checking_should_pass_without_oracle_home() {
        for data_library in DATA_LIBRARIES {
            let layout = Layout::new(&format!("flat-{data_library}"));
            let library = layout.file("libclntsh.so");
            let _: PathBuf = layout.file(data_library);
            assert_eq!(
                check_client_install(&library, None, NOT_LOADABLE),
                Ok(()),
                "{data_library}"
            );
        }
    }

    #[test]
    fn given_a_data_library_when_oracle_home_is_broken_should_pass() {
        let layout = Layout::new("flat-broken-home");
        let library = layout.file("libclntsh.so");
        let _: PathBuf = layout.file("libociei.so");
        assert_eq!(
            check_client_install(&library, Some(Path::new("/nonexistent")), NOT_LOADABLE),
            Ok(())
        );
    }

    #[cfg(unix)]
    #[test]
    fn given_a_link_to_a_client_with_a_data_library_when_checking_should_pass() {
        let layout = Layout::new("flat-linked");
        let _: PathBuf = layout.file("real/libclntsh.so");
        let _: PathBuf = layout.file("real/libociei.so");
        layout.directory("link");
        let library = layout.0.join("link/libclntsh.so");
        std::os::unix::fs::symlink(layout.0.join("real/libclntsh.so"), &library)
            .expect("link the library");
        assert_eq!(check_client_install(&library, None, NOT_LOADABLE), Ok(()));
    }

    #[test]
    fn given_a_data_library_that_the_loader_finds_when_checking_should_pass() {
        let layout = Layout::new("flat-loader");
        let library = layout.file("libclntsh.so");
        assert_eq!(
            check_client_install(&library, None, |name| name == "libociei.so"),
            Ok(())
        );
    }

    #[test]
    fn given_no_data_library_and_no_oracle_home_when_checking_should_name_the_library() {
        let layout = Layout::new("flat-without-data");
        let library = layout.file("libclntsh.so");
        let error = check_client_install(&library, None, NOT_LOADABLE).unwrap_err();
        assert_eq!(
            error,
            SetupError::ClientWithoutData {
                library: library.display().to_string()
            }
        );
        assert!(error.to_string().contains("libociei.so"));
        assert!(error.to_string().contains("ORACLE_HOME"));
    }

    #[test]
    fn given_a_complete_oracle_home_when_checking_should_pass() {
        let layout = Layout::new("home-complete");
        let library = layout.file("lib/libclntsh.so");
        complete_home(&layout);
        assert_eq!(
            check_client_install(&library, Some(&layout.0), NOT_LOADABLE),
            Ok(())
        );
    }

    #[test]
    fn given_an_oracle_home_missing_an_entry_when_checking_should_name_it() {
        for missing in ORACLE_HOME_ENTRIES {
            let layout = Layout::new(&format!("home-without-{}", missing.replace('/', "-")));
            let library = layout.file("lib/libclntsh.so");
            complete_home(&layout);
            let path = layout.0.join(missing);
            if path.is_dir() {
                fs::remove_dir_all(&path).expect("remove the directory");
            } else {
                fs::remove_file(&path).expect("remove the file");
            }
            let error = check_client_install(&library, Some(&layout.0), NOT_LOADABLE).unwrap_err();
            assert_eq!(
                error,
                SetupError::OracleHomeIncomplete {
                    home: layout.0.display().to_string(),
                    missing,
                },
                "{missing}"
            );
            assert!(error.to_string().contains(missing));
        }
    }

    #[test]
    fn given_a_library_that_does_not_exist_when_checking_should_leave_it_to_the_loader() {
        let layout = Layout::new("missing-library");
        assert_eq!(
            check_client_install(&layout.0.join("libclntsh.so"), None, NOT_LOADABLE),
            Ok(())
        );
    }

    #[test]
    fn given_a_bare_library_name_when_checking_should_skip() {
        assert_eq!(
            check_client_install(Path::new("libclntsh.so"), None, NOT_LOADABLE),
            Ok(())
        );
    }
}
