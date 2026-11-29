use std::path::{Path, PathBuf};

fn main() {
    let lock = rvl::lock::LockSet::load(&[PathBuf::from("input.lock.json")]);
    if let Ok(lock) = lock {
        let _ = lock.verify(Path::new("input.csv"));
    }
    let _ = rvl::profile::load_profile_from_path(Path::new("profile.yaml"));
}
