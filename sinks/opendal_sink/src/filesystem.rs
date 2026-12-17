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

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::{borrow::Cow, fs, io, path::Path, sync::Arc};

use iggy_connector_sdk::Error;
#[cfg(unix)]
use nix::unistd::{PathconfVar, pathconf};
use opendal::{
    Operator, OperatorUri,
    raw::{new_std_io_error, normalize_path},
};
use tokio::{task::spawn_blocking, time::timeout};

use crate::{config::ValidatedConfig, path::validate_filesystem_paths};

#[derive(Debug)]
pub struct Filesystem {
    root: Arc<Path>,
    pub(crate) segment_limit: usize,
}

impl Filesystem {
    pub(crate) async fn open(
        uri: OperatorUri,
        config: &ValidatedConfig,
        prefix: &str,
        template: &str,
    ) -> Result<(Operator, Self), Error> {
        // OpenDAL's filesystem builder also makes synchronous metadata and canonicalize calls.
        let (operator, root, name_max, path_max) = timeout(
            config.write_timeout,
            spawn_blocking(move || open_operator(&uri)),
        )
        .await
        .map_err(|_| Error::InitError("OpenDAL filesystem setup timed out".to_owned()))?
        .map_err(|_| Error::InitError("OpenDAL filesystem setup task failed".to_owned()))??;
        let segment_limit = validate_filesystem_paths(
            &root,
            prefix,
            template,
            config.formatter.output_format(),
            name_max,
            path_max,
        )?;
        Ok((
            operator,
            Self {
                root,
                segment_limit,
            },
        ))
    }

    pub(crate) async fn publish(
        &self,
        staging: &str,
        path: &str,
        if_not_exists: bool,
    ) -> opendal::Result<()> {
        let staging = self.root.join(normalize_path(staging));
        let destination = self.root.join(normalize_path(path));
        if if_not_exists {
            // A hard link creates the final directory entry only if it is absent.
            tokio::fs::hard_link(staging, &destination).await
        } else {
            tokio::fs::rename(staging, &destination).await
        }
        .map_err(new_std_io_error)?;

        #[cfg(unix)]
        {
            // OpenDAL syncs the file, but does not report which parent directories it created.
            let root = Arc::clone(&self.root);
            spawn_blocking(move || sync_parents(&destination, &root))
                .await
                .map_err(|error| new_std_io_error(error.into()))?
                .map_err(new_std_io_error)?;
        }
        Ok(())
    }
}

fn open_operator(uri: &OperatorUri) -> Result<(Operator, Arc<Path>, usize, usize), Error> {
    if uri
        .authority()
        .is_some_and(|host| !host.eq_ignore_ascii_case("localhost"))
        || uri.username().is_some()
        || uri.password().is_some()
    {
        return Err(Error::InvalidConfigValue(
            "OpenDAL filesystem URIs must refer to the local host".to_owned(),
        ));
    }
    let root = uri
        .option("root")
        .map(Cow::Borrowed)
        .or_else(|| uri.root().map(|root| Cow::Owned(format!("/{root}"))))
        .filter(|root| !root.is_empty())
        .ok_or_else(|| {
            Error::InvalidConfigValue("OpenDAL fs requires a nonempty root".to_owned())
        })?;
    let atomic_directory = match uri.option("atomic_write_dir") {
        Some("") => {
            return Err(Error::InvalidConfigValue(
                "OpenDAL atomic_write_dir cannot be empty".to_owned(),
            ));
        }
        Some(directory) => directory.to_owned(),
        None => Path::new(root.as_ref())
            .join(".iggy-opendal-tmp")
            .to_string_lossy()
            .into_owned(),
    };
    prepare_directories(Path::new(root.as_ref()), Path::new(&atomic_directory))?;
    let fs_uri = OperatorUri::new(
        "fs",
        [
            ("root".to_owned(), root.into_owned()),
            ("atomic_write_dir".to_owned(), atomic_directory),
        ],
    )
    .map_err(|_| Error::InvalidConfigValue("Invalid OpenDAL filesystem options".to_owned()))?;
    let operator = Operator::from_uri(fs_uri).map_err(|error| {
        Error::InitError(format!(
            "Failed to create OpenDAL operator: {}",
            error.kind()
        ))
    })?;
    let resolved: Arc<Path> = Arc::from(Path::new(&operator.info().root()));
    #[cfg(unix)]
    let (name_max, path_max) = (
        filesystem_limit(&resolved, PathconfVar::NAME_MAX, 255)?,
        filesystem_limit(&resolved, PathconfVar::PATH_MAX, usize::MAX)?,
    );
    #[cfg(not(unix))]
    let (name_max, path_max) = (255, 32_767);
    Ok((operator, resolved, name_max, path_max))
}

fn prepare_directories(root: &Path, atomic_directory: &Path) -> Result<(), Error> {
    let init_error = |error: io::Error| {
        Error::InitError(format!(
            "Cannot prepare OpenDAL directories: {}",
            error.kind()
        ))
    };
    #[cfg(unix)]
    {
        // If startup creates the root, persist its entry in the first existing parent too.
        let root = std::path::absolute(root).map_err(init_error)?;
        let mut existing = root.as_path();
        while !existing.try_exists().map_err(init_error)? {
            existing = existing
                .parent()
                .ok_or_else(|| init_error(io::ErrorKind::NotFound.into()))?;
        }
        if root != existing {
            fs::create_dir_all(&root).map_err(init_error)?;
            sync_parents(&root, existing).map_err(init_error)?;
        }
    }
    #[cfg(not(unix))]
    fs::create_dir_all(root).map_err(init_error)?;
    fs::create_dir_all(atomic_directory).map_err(init_error)?;
    #[cfg(unix)]
    if root.metadata().map_err(init_error)?.dev()
        != atomic_directory.metadata().map_err(init_error)?.dev()
    {
        return Err(Error::InvalidConfigValue(
            "OpenDAL atomic_write_dir and root must use the same filesystem".to_owned(),
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn sync_parents(path: &Path, root: &Path) -> io::Result<()> {
    for directory in path.ancestors().skip(1) {
        fs::File::open(directory)?.sync_all()?;
        if directory == root {
            break;
        }
    }
    Ok(())
}

#[cfg(unix)]
fn filesystem_limit(root: &Path, variable: PathconfVar, fallback: usize) -> Result<usize, Error> {
    let limit = pathconf(root, variable).map_err(|error| {
        Error::InitError(format!("Cannot read OpenDAL filesystem limit: {error}"))
    })?;
    Ok(limit
        .and_then(|bytes| usize::try_from(bytes).ok())
        .unwrap_or(fallback))
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::path::Path;

    use super::sync_parents;

    #[test]
    fn given_directory_without_sync_support_when_persisting_should_propagate_the_error() {
        // The Linux proc filesystem permits open but rejects fsync.
        assert!(sync_parents(Path::new("/proc/self"), Path::new("/proc")).is_err());
    }
}
