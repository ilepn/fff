use fff_search::{FilePickerOptions, LayerSnapshot, file_picker::FilePicker};
use std::{env, fs, path::Path, process::Command};

#[test]
fn snapshot_across_processes() {
    if let Some(dir) = env::var_os("FFF_TEST_RESTORE_DIR") {
        let dir = Path::new(&dir);
        for checkout in ["primary", "linked"] {
            let root = dir.join(checkout);
            let mut reader = picker(&root);
            reader
                .import_base(LayerSnapshot::load(dir.join("base.fff")).unwrap(), None)
                .unwrap();
            let file = reader.get_file_by_path(root.join("shared.rs")).unwrap();
            assert_eq!(
                fs::read_to_string(file.absolute_path(&reader, reader.base_path())).unwrap(),
                checkout
            );
            assert_eq!(paths(&reader), ["gone.rs", "shared.rs"]);
            reader.collect_files().unwrap();
            assert_eq!(
                paths(&reader),
                [format!("{checkout}.rs"), "shared.rs".to_string()]
            );
        }
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let primary = dir.join("primary");
    let repo = git2::Repository::init(&primary).unwrap();
    let mut index = repo.index().unwrap();
    for name in ["shared.rs", "gone.rs"] {
        fs::write(primary.join(name), "original").unwrap();
        index.add_path(Path::new(name)).unwrap();
    }
    index.write().unwrap();
    let tree = repo.find_tree(index.write_tree().unwrap()).unwrap();
    let sig = git2::Signature::now("Fixture", "test@example.invalid").unwrap();
    repo.commit(Some("HEAD"), &sig, &sig, "base", &tree, &[])
        .unwrap();
    repo.worktree("linked", &dir.join("linked"), None).unwrap();
    let mut writer = picker(&primary);
    writer.collect_files().unwrap();
    writer
        .export_layer(0)
        .unwrap()
        .save(dir.join("base.fff"))
        .unwrap();
    drop(writer);
    for checkout in ["primary", "linked"] {
        let root = dir.join(checkout);
        fs::write(root.join("shared.rs"), checkout).unwrap();
        fs::remove_file(root.join("gone.rs")).unwrap();
        fs::write(root.join(format!("{checkout}.rs")), "new").unwrap();
    }
    let status = Command::new(env::current_exe().unwrap())
        .args(["--exact", "snapshot_across_processes", "--nocapture"])
        .env("FFF_TEST_RESTORE_DIR", dir)
        .status()
        .unwrap();
    assert!(status.success());
}

fn picker(root: &Path) -> FilePicker {
    FilePicker::new(FilePickerOptions {
        base_path: root.to_string_lossy().into_owned(),
        watch: false,
        ..Default::default()
    })
    .unwrap()
}

fn paths(p: &FilePicker) -> Vec<String> {
    let mut names: Vec<_> = p
        .get_files()
        .iter()
        .filter(|f| !f.is_deleted())
        .map(|f| f.relative_path(p))
        .collect();
    names.sort();
    names
}
