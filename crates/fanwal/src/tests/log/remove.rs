use std::path::PathBuf;

use super::*;
use crate::testing::{append_all, builder, temp_dir};

/// The names in `dir`, sorted.
fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .expect("lists")
        .map(|entry| {
            entry
                .expect("an entry")
                .file_name()
                .into_string()
                .expect("UTF-8")
        })
        .collect();
    names.sort();
    names
}

/// A directory `name` in `parent` with a few files, as a log's.
fn fake_log(parent: &Path, name: &str) -> PathBuf {
    let dir = parent.join(name);
    std::fs::create_dir(&dir).expect("creates");
    for file in ["00000000000000000000.seg", "free-1"] {
        std::fs::write(dir.join(file), b"data").expect("writes");
    }
    dir
}

#[test]
fn split_takes_the_parent_and_the_name() {
    assert_eq!(
        split(Path::new("/data/log")),
        Some((Path::new("/data"), "log"))
    );
    assert_eq!(split(Path::new("log")), Some((Path::new("."), "log")));
    assert_eq!(split(Path::new("/")), None, "the root has no name");
}

#[compio::test]
async fn remove_takes_the_directory_away_and_keeps_its_neighbours() {
    let top = temp_dir();
    let dir = fake_log(top.path(), "log");
    fake_log(top.path(), "log2");
    fake_log(top.path(), "log.deleting-x");
    std::fs::write(top.path().join("log.deleting-"), b"").expect("writes");
    remove(&dir).await.expect("removes");
    assert_eq!(
        names(top.path()),
        ["log.deleting-", "log.deleting-x", "log2"],
        "only the log goes"
    );
}

#[compio::test]
async fn remove_of_a_missing_directory_succeeds() {
    let top = temp_dir();
    remove(top.path().join("log")).await.expect("nothing to do");
    remove(top.path().join("missing/log"))
        .await
        .expect("nor with a missing parent");
}

#[compio::test]
async fn remove_finishes_earlier_deletes() {
    let top = temp_dir();
    let dir = fake_log(top.path(), "log");
    fake_log(top.path(), "log.deleting-0");
    fake_log(top.path(), "log.deleting-7");
    remove(&dir).await.expect("removes");
    assert!(names(top.path()).is_empty(), "every leftover goes too");

    fake_log(top.path(), "log.deleting-3");
    remove(&dir).await.expect("removes");
    assert!(names(top.path()).is_empty(), "leftovers go without the log");
}

#[compio::test]
async fn remove_renames_past_the_highest_leftover() {
    let top = temp_dir();
    let dir = fake_log(top.path(), "log");
    std::fs::write(top.path().join("log.deleting-4"), b"").expect("writes");
    // A file where a directory should be can't be removed, so the log stays
    // under its new name.
    let error = remove(&dir).await.expect_err("the leftover is a file");
    assert!(matches!(error, Error::Io(_)), "{error:?}");
    let names = names(top.path());
    assert!(
        names.contains(&"log.deleting-4".to_owned())
            && names
                .iter()
                .all(|name| name == "log.deleting-4" || name == "log.deleting-5"),
        "the log took the next number: {names:?}"
    );
}

#[compio::test]
async fn remove_of_a_path_without_a_name_fails() {
    let error = remove("/").await.expect_err("no name");
    assert!(
        matches!(&error, Error::Io(error) if error.kind() == io::ErrorKind::InvalidInput),
        "{error:?}"
    );
}

#[compio::test]
async fn delete_leaves_nothing_behind() {
    let top = temp_dir();
    let dir = top.path().join("log");
    let log = builder(&dir).open().await.expect("opens");
    append_all(&log, 0..800).await;
    log.delete().await.expect("deletes");
    assert!(names(top.path()).is_empty(), "no directory left");
}

#[compio::test]
async fn a_second_delete_succeeds() {
    let top = temp_dir();
    let dir = top.path().join("log");
    let log = builder(&dir).open().await.expect("opens");
    append_all(&log, 0..10).await;
    log.clone().delete().await.expect("deletes");
    log.delete().await.expect("nothing left to do");
    assert!(names(top.path()).is_empty(), "no directory left");
}

#[compio::test]
async fn a_failed_delete_is_finished_by_another_delete() {
    use std::os::unix::fs::PermissionsExt;

    let top = temp_dir();
    let dir = top.path().join("log");
    let log = builder(&dir).open().await.expect("opens");
    append_all(&log, 0..10).await;
    // A leftover that can't be emptied fails the removal, after the rename.
    let stuck = fake_log(top.path(), "log.deleting-0");
    std::fs::set_permissions(&stuck, std::fs::Permissions::from_mode(0o500)).expect("chmod");
    if std::fs::write(stuck.join("probe"), b"").is_ok() {
        // Permissions don't hold (as root): nothing to test.
        return;
    }
    let other = log.clone();
    let error = log
        .delete()
        .await
        .expect_err("the leftover can't be removed");
    assert!(matches!(error, Error::Io(_)), "{error:?}");
    assert!(!dir.exists(), "the log was renamed away");

    std::fs::set_permissions(&stuck, std::fs::Permissions::from_mode(0o700)).expect("chmod");
    other.delete().await.expect("finishes");
    assert!(names(top.path()).is_empty(), "no directory left");
}

#[compio::test]
async fn open_removes_leftovers_and_starts_an_empty_log() {
    let top = temp_dir();
    let dir = top.path().join("log");
    let log = builder(&dir).open().await.expect("opens");
    append_all(&log, 0..10).await;
    log.close().await.expect("closes");
    std::fs::rename(&dir, top.path().join("log.deleting-0")).expect("renames");
    fake_log(top.path(), "log.deleting-1");

    let log = builder(&dir).open().await.expect("opens");
    assert_eq!(log.head(), 0, "a new log");
    assert_eq!(names(top.path()), ["log"], "the leftovers are gone");
    log.close().await.expect("closes");
}

#[compio::test]
async fn open_keeps_a_log_and_removes_only_its_own_leftovers() {
    let top = temp_dir();
    let dir = top.path().join("log");
    let log = builder(&dir).open().await.expect("opens");
    append_all(&log, 0..10).await;
    log.close().await.expect("closes");
    fake_log(top.path(), "log.deleting-2");
    fake_log(top.path(), "other.deleting-2");

    let log = builder(&dir).open().await.expect("opens");
    assert_eq!(log.head(), 10, "the log is kept");
    assert_eq!(names(top.path()), ["log", "other.deleting-2"]);
    log.close().await.expect("closes");
}

#[compio::test]
async fn the_root_has_no_leftovers() {
    remove_leftovers(Path::new("/"))
        .await
        .expect("nothing named, nothing to clear");
}

#[compio::test]
async fn a_parent_that_isnt_a_directory_fails() {
    let dir = temp_dir();
    let file = dir.path().join("file");
    std::fs::write(&file, b"not a directory").expect("writes");
    let log = file.join("log");
    let removed = remove(&log).await;
    assert!(
        matches!(&removed, Err(Error::Io(error)) if error.kind() != io::ErrorKind::NotFound),
        "the log's path can't be looked at: {removed:?}"
    );
    let cleared = remove_leftovers(&log).await;
    assert!(
        matches!(&cleared, Err(Error::Io(_))),
        "its parent can't be listed: {cleared:?}"
    );
}
