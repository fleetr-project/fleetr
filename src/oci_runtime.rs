//! Adapter from [`fleetr_runtime::Runtime`] to the agent's [`ContainerRuntime`].
//!
//! A container is identified to the runtime as `<pod>.<container>`. The image of a
//! container is `rootfs:<dir>`: `<dir>` is an unpacked root filesystem used read-only as
//! the lower layer. The container's `command` is the process to run, `args[0]` being a
//! path inside the rootfs. Memory and CPU limits are not applied yet.
//!
//! shortcut: images are plain rootfs directories prepared by the operator; unpacking an
//! OCI layout (fleetr_runtime::oci writes them) and pulling images come with the
//! registry client in Phase 2. Resource limits from the Container spec are not mapped to
//! cgroup limits until a workload needs them.

use fleetr_agent::sync::RuntimeError;
use fleetr_agent::{ContainerKey, ContainerRuntime, ContainerState, RunningContainer};
use fleetr_api::types::Container;
use fleetr_runtime::{Limits, Runtime, Spec, State};
use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::time::Duration;

const IMAGE_PREFIX: &str = "rootfs:";

pub struct OciRuntime {
    rt: Runtime,
    /// What each running container was started from, as the agent compares specs.
    specs: BTreeMap<ContainerKey, Container>,
    /// How much of each container's log file `take_output` already returned.
    read: BTreeMap<ContainerKey, u64>,
}

/// The runtime id of a container; the runtime allows up to 64 bytes without `/`.
fn id(key: &ContainerKey) -> String {
    format!("{}.{}", key.pod, key.container)
}

fn other(e: impl std::fmt::Display) -> RuntimeError {
    RuntimeError::Other(e.to_string())
}

/// `rootfs:<dir>` -> the directory.
pub fn rootfs_of(image: &str) -> Result<PathBuf, RuntimeError> {
    image
        .strip_prefix(IMAGE_PREFIX)
        .filter(|d| !d.is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| {
            other(format!(
                "image {image:?} must look like {IMAGE_PREFIX}<dir>"
            ))
        })
}

impl OciRuntime {
    pub fn new(state_dir: impl Into<PathBuf>) -> std::io::Result<OciRuntime> {
        Ok(OciRuntime {
            rt: Runtime::new(state_dir)?,
            specs: BTreeMap::new(),
            read: BTreeMap::new(),
        })
    }
}

impl ContainerRuntime for OciRuntime {
    fn start(&mut self, key: &ContainerKey, spec: &Container) -> Result<(), RuntimeError> {
        if self.specs.contains_key(key) {
            return Err(RuntimeError::AlreadyExists(key.clone()));
        }
        let rootfs = rootfs_of(&spec.image)?;
        let run = Spec {
            rootfs,
            args: spec.command.clone(),
            env: spec.env.clone(),
            limits: Limits::default(),
        };
        self.rt.start(&id(key), &run).map_err(other)?;
        self.specs.insert(key.clone(), spec.clone());
        self.read.insert(key.clone(), 0);
        Ok(())
    }

    fn stop(&mut self, key: &ContainerKey) -> Result<(), RuntimeError> {
        if self.specs.remove(key).is_none() {
            return Err(RuntimeError::NotFound(key.clone()));
        }
        self.read.remove(key);
        self.rt
            .stop(&id(key), Duration::from_secs(2))
            .map_err(other)
    }

    fn list(&self) -> Vec<RunningContainer> {
        let states: BTreeMap<String, State> = self
            .rt
            .list()
            .into_iter()
            .map(|i| (i.id, i.state))
            .collect();
        self.specs
            .iter()
            .filter_map(|(key, spec)| {
                let state = match states.get(&id(key))? {
                    State::Running => ContainerState::Running,
                    State::Exited(code) => ContainerState::Exited { code: *code },
                };
                Some(RunningContainer {
                    key: key.clone(),
                    spec: spec.clone(),
                    state,
                })
            })
            .collect()
    }

    fn take_output(&mut self, key: &ContainerKey) -> Result<Vec<u8>, RuntimeError> {
        let path = self
            .rt
            .log_path(&id(key))
            .ok_or_else(|| RuntimeError::NotFound(key.clone()))?;
        let mut f = std::fs::File::open(path).map_err(other)?;
        let done = self.read.entry(key.clone()).or_insert(0);
        f.seek(SeekFrom::Start(*done)).map_err(other)?;
        let mut out = Vec::new();
        f.read_to_end(&mut out).map_err(other)?;
        *done += out.len() as u64;
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_must_name_a_rootfs_directory() {
        assert_eq!(
            rootfs_of("rootfs:/var/img/a").unwrap(),
            PathBuf::from("/var/img/a")
        );
        assert!(rootfs_of("rootfs:").is_err());
        assert!(rootfs_of("docker.io/library/nginx").is_err());
    }

    #[test]
    fn container_ids_combine_pod_and_container() {
        let key = ContainerKey {
            pod: "web-1".into(),
            container: "main".into(),
        };
        assert_eq!(id(&key), "web-1.main");
    }
}
