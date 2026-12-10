use super::*;
use std::os::unix::fs::symlink;
fn call(name: &str, args: Value) -> ToolCall {
    ToolCall {
        id: "search".into(),
        name: name.into(),
        arguments: args,
    }
}
#[test]
fn searchPatternsModesContextLimitsAndUtf8() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("src")).unwrap();
    std::fs::write(dir.path().join("src/a.rs"), "before\n星月 code\nAFTER\n").unwrap();
    std::fs::write(dir.path().join("b.txt"), "CODE\ncode\n").unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    let control = Control::default();
    let globResult = workspace
        .search(&call("Glob", json!({"pattern":"**/*.rs"})), &control)
        .unwrap();
    assert_eq!(globResult["results"], json!([{"path":"src/a.rs"}]));
    let result = workspace
        .search(
            &call("Grep", json!({"pattern":"code","glob":"*.rs","context":1})),
            &control,
        )
        .unwrap();
    assert_eq!(result["results"].as_array().unwrap().len(), 3);
    assert_eq!(result["results"][1]["text"], "星月 code");
    let result = workspace
        .search(
            &call(
                "Grep",
                json!({"pattern":"code","caseInsensitive":true,"outputMode":"count"}),
            ),
            &control,
        )
        .unwrap();
    assert_eq!(result["results"][0], json!({"path":"b.txt","matches":2}));
    let result = workspace
        .search(
            &call(
                "Grep",
                json!({"pattern":"code","outputMode":"filesWithMatches","limit":1}),
            ),
            &control,
        )
        .unwrap();
    assert_eq!(result["results"].as_array().unwrap().len(), 1);
    assert_eq!(result["truncated"], true);
    let result = workspace
        .search(
            &call("Grep", json!({"pattern":"code","offset":1})),
            &control,
        )
        .unwrap();
    assert_eq!(result["results"][0]["path"], "src/a.rs");
    assert!(
        workspace
            .search(&call("Grep", json!({"pattern":"["})), &control)
            .is_err()
    );
    control.cancel.cancel();
    assert_eq!(
        workspace
            .search(&call("Glob", json!({"pattern":"*"})), &control)
            .unwrap_err()
            .code,
        "run.cancelled"
    );
}
#[test]
fn globListsByLevel() {
    let dir = tempfile::tempdir().unwrap();
    for folder in ["docs", "src/app"] {
        std::fs::create_dir_all(dir.path().join(folder)).unwrap();
    }
    for file in ["README.md", "docs/a.md", "src/main.rs", "src/app/view.rs"] {
        std::fs::write(dir.path().join(file), "text").unwrap();
    }
    let workspace = Workspace::open(dir.path()).unwrap();
    let listed = |arguments: Value| -> Vec<String> {
        let result = workspace
            .search(&call("Glob", arguments), &Control::default())
            .unwrap();
        let results = result["results"].as_array().unwrap();
        results
            .iter()
            .map(|found| found["path"].as_str().unwrap().to_owned())
            .collect()
    };
    let top = ["README.md", "docs/", "src/"];
    assert_eq!(listed(json!({"pattern":"*"})), top);
    assert_eq!(listed(json!({"pattern":"./*"})), top);
    assert_eq!(listed(json!({"pattern":"*.md"})), ["README.md"]);
    assert_eq!(
        listed(json!({"pattern":"src/*"})),
        ["src/app/", "src/main.rs"]
    );
    assert_eq!(
        listed(json!({"pattern":"*","path":"src"})),
        ["src/app/", "src/main.rs"]
    );
    let rust = ["src/app/view.rs", "src/main.rs"];
    assert_eq!(listed(json!({"pattern":"**/*.rs"})), rust);
    assert_eq!(listed(json!({"pattern":"**/*.rs","path":"src"})), rust);
    assert_eq!(listed(json!({"pattern":"src/**"})), rust);
}
#[test]
fn searchDoesNotEscapeOrFollowSpecialFilesAndReportsSkips() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("secret"), "SECRET").unwrap();
    symlink(outside.path(), dir.path().join("link")).unwrap();
    std::fs::hard_link(outside.path().join("secret"), dir.path().join("hard")).unwrap();
    rustix::fs::mknodat(
        rustix::fs::CWD,
        dir.path().join("fifo"),
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::RWXU,
        0,
    )
    .unwrap();
    std::fs::write(dir.path().join("binary"), [0, 255, 1]).unwrap();
    std::fs::write(dir.path().join("huge"), vec![b'x'; MAX_FILE + 1]).unwrap();
    std::fs::write(dir.path().join(".hidden"), "SECRET").unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    let control = Control::default();
    let result = workspace
        .search(&call("Grep", json!({"pattern":"SECRET"})), &control)
        .unwrap();
    assert!(result["results"].as_array().unwrap().is_empty());
    assert!(result["skipped"].as_u64().unwrap() >= 5);
    for path in ["../secret", "/etc/passwd", "link/secret", "fifo"] {
        assert!(
            workspace
                .search(
                    &call("Grep", json!({"pattern":"SECRET","path":path})),
                    &control
                )
                .is_err()
        );
    }
    let result = workspace
        .search(
            &call("Grep", json!({"pattern":"SECRET","includeHidden":true})),
            &control,
        )
        .unwrap();
    assert_eq!(result["results"][0]["path"], ".hidden");
}
#[test]
fn longLinesAreBoundedAndFlagged() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("long"), "星".repeat(10000)).unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    let result = workspace
        .search(&call("Grep", json!({"pattern":"星"})), &Control::default())
        .unwrap();
    assert_eq!(result["truncated"], true);
    assert_eq!(result["results"][0]["lineTruncated"], true);
    assert!(result["results"][0]["text"].as_str().unwrap().len() <= 8192);
}

#[test]
fn searchWithoutPatternIsRejectedInsteadOfMatchingEverything() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.txt"), "line\n").unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    let control = Control::default();
    for name in ["Glob", "Grep"] {
        assert_eq!(
            workspace
                .search(&call(name, json!({})), &control)
                .unwrap_err()
                .code,
            "tool.invalidArguments",
            "{name}"
        );
    }
    assert_eq!(
        workspace
            .search(
                &call("Grep", json!({"pattern":"line","limit":"many"})),
                &control
            )
            .unwrap_err()
            .code,
        "tool.invalidArguments"
    );
}
fn tree(root: &std::path::Path, files: &[(&str, &str)]) {
    for (path, text) in files {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
}
fn paths(result: &Value) -> Vec<String> {
    result["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["path"].as_str().unwrap().to_owned())
        .collect()
}
fn grep(workspace: &Workspace, arguments: Value) -> Value {
    let mut arguments = arguments;
    arguments["pattern"] = json!("needle");
    arguments["outputMode"] = json!("filesWithMatches");
    workspace
        .search(&call("Grep", arguments), &Control::default())
        .unwrap()
}
/// A repository whose ignore files use negation, anchoring, directory patterns,
/// nesting, `.ignore`, `info/exclude` and the built-in names.
fn repository() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    tree(
        dir.path(),
        &[
            (
                ".gitignore",
                "build/\n*.log\n!keep.log\n/rootonly.txt\n!dist/\n# comment\n",
            ),
            (".git/info/exclude", "secret.txt\n"),
            (".git/HEAD", "needle\n"),
            (".hg/store", "needle\n"),
            (".cache/hidden.txt", "needle\n"),
            ("build/out.txt", "needle\n"),
            ("app.log", "needle\n"),
            ("keep.log", "needle\n"),
            ("rootonly.txt", "needle\n"),
            ("secret.txt", "needle\n"),
            ("dist/tracked.txt", "needle\n"),
            ("node_modules/pkg/index.js", "needle\n"),
            ("sub/.gitignore", "local.txt\na.txt\n"),
            ("sub/.ignore", "!a.txt\n"),
            ("sub/a.txt", "needle\n"),
            ("sub/local.txt", "needle\n"),
            ("sub/rootonly.txt", "needle\n"),
            ("sub/deep/x.log", "needle\n"),
            ("sub/deep/build", "needle\n"),
        ],
    );
    dir
}
#[test]
fn searchAppliesTheIgnoreFilesOfTheWorkspaceLikeGit() {
    let dir = repository();
    let workspace = Workspace::open(dir.path()).unwrap();
    let result = grep(&workspace, json!({}));
    // `build/` only names directories; `sub/deep/build` is a file and stays.
    assert_eq!(
        paths(&result),
        [
            "dist/tracked.txt",
            "keep.log",
            "sub/a.txt",
            "sub/deep/build",
            "sub/rootonly.txt"
        ]
    );
    // app.log, build, node_modules, rootonly.txt, secret.txt, sub/local.txt, sub/deep/x.log
    assert_eq!(result["ignored"], 7);
    assert_eq!(result["truncated"], false);
    assert_eq!(result["skipped"], 0);
    let globbed = workspace
        .search(
            &call("Glob", json!({"pattern":"**/*.txt"})),
            &Control::default(),
        )
        .unwrap();
    assert_eq!(
        paths(&globbed),
        ["dist/tracked.txt", "sub/a.txt", "sub/rootonly.txt"]
    );
}
#[test]
fn aSearchBelowTheRootAppliesTheRulesOfItsAncestors() {
    let dir = repository();
    let workspace = Workspace::open(dir.path()).unwrap();
    let result = grep(&workspace, json!({"path":"sub/deep"}));
    assert_eq!(paths(&result), ["sub/deep/build"]);
    assert_eq!(result["ignored"], 1);
    // A named directory is searched even when a rule ignores it.
    let result = grep(&workspace, json!({"path":"build"}));
    assert_eq!(paths(&result), ["build/out.txt"]);
    // A named file is searched as named.
    let result = grep(&workspace, json!({"path":"app.log"}));
    assert_eq!(paths(&result), ["app.log"]);
}
#[test]
fn includeIgnoredSearchesIgnoredEntriesButNeverVersionControl() {
    let dir = repository();
    let workspace = Workspace::open(dir.path()).unwrap();
    let result = grep(&workspace, json!({"includeIgnored":true}));
    assert_eq!(result["ignored"], 0);
    let found = paths(&result);
    assert_eq!(found.len(), 12, "{found:?}");
    assert!(found.contains(&"node_modules/pkg/index.js".to_owned()));
    assert!(found.contains(&"build/out.txt".to_owned()));
    assert!(!found.iter().any(|path| path.starts_with('.')));
    let result = grep(
        &workspace,
        json!({"includeIgnored":true,"includeHidden":true}),
    );
    let found = paths(&result);
    assert!(found.contains(&".cache/hidden.txt".to_owned()));
    assert!(
        !found
            .iter()
            .any(|path| path.starts_with(".git/") || path.starts_with(".hg/"))
    );
    let result = grep(&workspace, json!({"includeHidden":true}));
    assert!(paths(&result).contains(&".cache/hidden.txt".to_owned()));
    assert!(!paths(&result).contains(&"build/out.txt".to_owned()));
}
#[test]
fn ignoreFilesThatCannotBeAppliedMakeTheResultIncomplete() {
    for (name, setup) in [
        ("symlink", 0),
        ("oversized", 1),
        ("notUtf8", 2),
        ("directory", 3),
    ] {
        let dir = tempfile::tempdir().unwrap();
        tree(
            dir.path(),
            &[("a/hit.txt", "needle\n"), ("rules", "hit.txt\n")],
        );
        let rules = dir.path().join("a/.gitignore");
        match setup {
            0 => symlink(dir.path().join("rules"), &rules).unwrap(),
            1 => std::fs::write(&rules, "x\n".repeat(40_000)).unwrap(),
            2 => std::fs::write(&rules, b"hit.txt\n\xff\n").unwrap(),
            _ => std::fs::create_dir(&rules).unwrap(),
        }
        let workspace = Workspace::open(dir.path()).unwrap();
        let result = grep(&workspace, json!({}));
        assert_eq!(paths(&result), ["a/hit.txt"], "{name}");
        assert_eq!(result["skipped"], 1, "{name}");
        assert_eq!(result["truncated"], true, "{name}");
        // The rule file outside the walk is not read through the symlink.
        assert_eq!(result["ignored"], 0, "{name}");
    }
}
#[test]
fn aWorkspaceWithoutIgnoreFilesKeepsTheBuiltInExclusions() {
    let dir = tempfile::tempdir().unwrap();
    tree(
        dir.path(),
        &[
            ("target/debug/x", "needle\n"),
            ("node_modules/x", "needle\n"),
            ("src/main.rs", "needle\n"),
        ],
    );
    let workspace = Workspace::open(dir.path()).unwrap();
    let result = grep(&workspace, json!({}));
    assert_eq!(paths(&result), ["src/main.rs"]);
    assert_eq!(result["ignored"], 2);
}
