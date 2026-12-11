use super::*;
use std::os::unix::fs::symlink;
fn Call(Name: &str, Args: Value) -> ToolCall {
    ToolCall {
        Id: "Search".into(),
        Name: Name.into(),
        Arguments: Args,
    }
}
#[test]
fn SearchPatternsModesContextLimitsAndUtf8() {
    let Dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(Dir.path().join("src")).unwrap();
    std::fs::write(Dir.path().join("src/a.rs"), "before\n星月 code\nAFTER\n").unwrap();
    std::fs::write(Dir.path().join("b.txt"), "CODE\ncode\n").unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let Control = Control::default();
    let GlobResult = Workspace
        .Search(&Call("Glob", json!({"Pattern":"**/*.rs"})), &Control)
        .unwrap();
    assert_eq!(GlobResult["Results"], json!([{"Path":"src/a.rs"}]));
    let Result = Workspace
        .Search(
            &Call("Grep", json!({"Pattern":"code","Glob":"*.rs","Context":1})),
            &Control,
        )
        .unwrap();
    assert_eq!(Result["Results"].as_array().unwrap().len(), 3);
    assert_eq!(Result["Results"][1]["Text"], "星月 code");
    let Result = Workspace
        .Search(
            &Call(
                "Grep",
                json!({"Pattern":"code","CaseInsensitive":true,"OutputMode":"Count"}),
            ),
            &Control,
        )
        .unwrap();
    assert_eq!(Result["Results"][0], json!({"Path":"b.txt","Matches":2}));
    let Result = Workspace
        .Search(
            &Call(
                "Grep",
                json!({"Pattern":"code","OutputMode":"FilesWithMatches","Limit":1}),
            ),
            &Control,
        )
        .unwrap();
    assert_eq!(Result["Results"].as_array().unwrap().len(), 1);
    assert_eq!(Result["Truncated"], true);
    let Result = Workspace
        .Search(
            &Call("Grep", json!({"Pattern":"code","Offset":1})),
            &Control,
        )
        .unwrap();
    assert_eq!(Result["Results"][0]["Path"], "src/a.rs");
    assert!(
        Workspace
            .Search(&Call("Grep", json!({"Pattern":"["})), &Control)
            .is_err()
    );
    Control.Cancel.cancel();
    assert_eq!(
        Workspace
            .Search(&Call("Glob", json!({"Pattern":"*"})), &Control)
            .unwrap_err()
            .Code,
        "Run.Cancelled"
    );
}
#[test]
fn GlobListsByLevel() {
    let Dir = tempfile::tempdir().unwrap();
    for Folder in ["docs", "src/app"] {
        std::fs::create_dir_all(Dir.path().join(Folder)).unwrap();
    }
    for File in ["README.md", "docs/a.md", "src/main.rs", "src/app/view.rs"] {
        std::fs::write(Dir.path().join(File), "Text").unwrap();
    }
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let Listed = |Arguments: Value| -> Vec<String> {
        let Result = Workspace
            .Search(&Call("Glob", Arguments), &Control::default())
            .unwrap();
        let Results = Result["Results"].as_array().unwrap();
        Results
            .iter()
            .map(|Found| Found["Path"].as_str().unwrap().to_owned())
            .collect()
    };
    let Top = ["README.md", "docs/", "src/"];
    assert_eq!(Listed(json!({"Pattern":"*"})), Top);
    assert_eq!(Listed(json!({"Pattern":"./*"})), Top);
    assert_eq!(Listed(json!({"Pattern":"*.md"})), ["README.md"]);
    assert_eq!(
        Listed(json!({"Pattern":"src/*"})),
        ["src/app/", "src/main.rs"]
    );
    assert_eq!(
        Listed(json!({"Pattern":"*","Path":"src"})),
        ["src/app/", "src/main.rs"]
    );
    let Rust = ["src/app/view.rs", "src/main.rs"];
    assert_eq!(Listed(json!({"Pattern":"**/*.rs"})), Rust);
    assert_eq!(Listed(json!({"Pattern":"**/*.rs","Path":"src"})), Rust);
    assert_eq!(Listed(json!({"Pattern":"src/**"})), Rust);
}
#[test]
fn SearchDoesNotEscapeOrFollowSpecialFilesAndReportsSkips() {
    let Dir = tempfile::tempdir().unwrap();
    let Outside = tempfile::tempdir().unwrap();
    std::fs::write(Outside.path().join("secret"), "SECRET").unwrap();
    symlink(Outside.path(), Dir.path().join("link")).unwrap();
    std::fs::hard_link(Outside.path().join("secret"), Dir.path().join("hard")).unwrap();
    rustix::fs::mknodat(
        rustix::fs::CWD,
        Dir.path().join("fifo"),
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::RWXU,
        0,
    )
    .unwrap();
    std::fs::write(Dir.path().join("binary"), [0, 255, 1]).unwrap();
    std::fs::write(Dir.path().join("huge"), vec![b'x'; MaxFile + 1]).unwrap();
    std::fs::write(Dir.path().join(".hidden"), "SECRET").unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let Control = Control::default();
    let Result = Workspace
        .Search(&Call("Grep", json!({"Pattern":"SECRET"})), &Control)
        .unwrap();
    assert!(Result["Results"].as_array().unwrap().is_empty());
    assert!(Result["Skipped"].as_u64().unwrap() >= 5);
    for Path in ["../secret", "/etc/passwd", "link/secret", "fifo"] {
        assert!(
            Workspace
                .Search(
                    &Call("Grep", json!({"Pattern":"SECRET","Path":Path})),
                    &Control
                )
                .is_err()
        );
    }
    let Result = Workspace
        .Search(
            &Call("Grep", json!({"Pattern":"SECRET","IncludeHidden":true})),
            &Control,
        )
        .unwrap();
    assert_eq!(Result["Results"][0]["Path"], ".hidden");
}
#[test]
fn LongLinesAreBoundedAndFlagged() {
    let Dir = tempfile::tempdir().unwrap();
    std::fs::write(Dir.path().join("long"), "星".repeat(10000)).unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let Result = Workspace
        .Search(&Call("Grep", json!({"Pattern":"星"})), &Control::default())
        .unwrap();
    assert_eq!(Result["Truncated"], true);
    assert_eq!(Result["Results"][0]["LineTruncated"], true);
    assert!(Result["Results"][0]["Text"].as_str().unwrap().len() <= 8192);
}

#[test]
fn SearchWithoutPatternIsRejectedInsteadOfMatchingEverything() {
    let Dir = tempfile::tempdir().unwrap();
    std::fs::write(Dir.path().join("a.txt"), "line\n").unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let Control = Control::default();
    for Name in ["Glob", "Grep"] {
        assert_eq!(
            Workspace
                .Search(&Call(Name, json!({})), &Control)
                .unwrap_err()
                .Code,
            "Tool.InvalidArguments",
            "{Name}"
        );
    }
    assert_eq!(
        Workspace
            .Search(
                &Call("Grep", json!({"Pattern":"line","Limit":"many"})),
                &Control
            )
            .unwrap_err()
            .Code,
        "Tool.InvalidArguments"
    );
}
fn Tree(Root: &std::path::Path, Files: &[(&str, &str)]) {
    for (Path, Text) in Files {
        let Path = Root.join(Path);
        std::fs::create_dir_all(Path.parent().unwrap()).unwrap();
        std::fs::write(Path, Text).unwrap();
    }
}
fn Paths(Result: &Value) -> Vec<String> {
    Result["Results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|Entry| Entry["Path"].as_str().unwrap().to_owned())
        .collect()
}
fn Grep(Workspace: &Workspace, Arguments: Value) -> Value {
    let mut Arguments = Arguments;
    Arguments["Pattern"] = json!("needle");
    Arguments["OutputMode"] = json!("FilesWithMatches");
    Workspace
        .Search(&Call("Grep", Arguments), &Control::default())
        .unwrap()
}
/// A repository whose ignore files use negation, anchoring, directory patterns,
/// nesting, `.ignore`, `info/exclude` and the built-in names.
fn Repository() -> tempfile::TempDir {
    let Dir = tempfile::tempdir().unwrap();
    Tree(
        Dir.path(),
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
    Dir
}
#[test]
fn SearchAppliesTheIgnoreFilesOfTheWorkspaceLikeGit() {
    let Dir = Repository();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let Result = Grep(&Workspace, json!({}));
    // `build/` only names directories; `sub/deep/build` is a file and stays.
    assert_eq!(
        Paths(&Result),
        [
            "dist/tracked.txt",
            "keep.log",
            "sub/a.txt",
            "sub/deep/build",
            "sub/rootonly.txt"
        ]
    );
    // app.log, build, node_modules, rootonly.txt, secret.txt, sub/local.txt, sub/deep/x.log
    assert_eq!(Result["Ignored"], 7);
    assert_eq!(Result["Truncated"], false);
    assert_eq!(Result["Skipped"], 0);
    let Globbed = Workspace
        .Search(
            &Call("Glob", json!({"Pattern":"**/*.txt"})),
            &Control::default(),
        )
        .unwrap();
    assert_eq!(
        Paths(&Globbed),
        ["dist/tracked.txt", "sub/a.txt", "sub/rootonly.txt"]
    );
}
#[test]
fn ASearchBelowTheRootAppliesTheRulesOfItsAncestors() {
    let Dir = Repository();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let Result = Grep(&Workspace, json!({"Path":"sub/deep"}));
    assert_eq!(Paths(&Result), ["sub/deep/build"]);
    assert_eq!(Result["Ignored"], 1);
    // A named directory is searched even when a rule ignores it.
    let Result = Grep(&Workspace, json!({"Path":"build"}));
    assert_eq!(Paths(&Result), ["build/out.txt"]);
    // A named file is searched as named.
    let Result = Grep(&Workspace, json!({"Path":"app.log"}));
    assert_eq!(Paths(&Result), ["app.log"]);
}
#[test]
fn IncludeIgnoredSearchesIgnoredEntriesButNeverVersionControl() {
    let Dir = Repository();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let Result = Grep(&Workspace, json!({"IncludeIgnored":true}));
    assert_eq!(Result["Ignored"], 0);
    let Found = Paths(&Result);
    assert_eq!(Found.len(), 12, "{Found:?}");
    assert!(Found.contains(&"node_modules/pkg/index.js".to_owned()));
    assert!(Found.contains(&"build/out.txt".to_owned()));
    assert!(!Found.iter().any(|Path| Path.starts_with('.')));
    let Result = Grep(
        &Workspace,
        json!({"IncludeIgnored":true,"IncludeHidden":true}),
    );
    let Found = Paths(&Result);
    assert!(Found.contains(&".cache/hidden.txt".to_owned()));
    assert!(
        !Found
            .iter()
            .any(|Path| Path.starts_with(".git/") || Path.starts_with(".hg/"))
    );
    let Result = Grep(&Workspace, json!({"IncludeHidden":true}));
    assert!(Paths(&Result).contains(&".cache/hidden.txt".to_owned()));
    assert!(!Paths(&Result).contains(&"build/out.txt".to_owned()));
}
#[test]
fn IgnoreFilesThatCannotBeAppliedMakeTheResultIncomplete() {
    for (Name, Setup) in [
        ("symlink", 0),
        ("oversized", 1),
        ("notUtf8", 2),
        ("directory", 3),
    ] {
        let Dir = tempfile::tempdir().unwrap();
        Tree(
            Dir.path(),
            &[("a/hit.txt", "needle\n"), ("rules", "hit.txt\n")],
        );
        let Rules = Dir.path().join("a/.gitignore");
        match Setup {
            0 => symlink(Dir.path().join("rules"), &Rules).unwrap(),
            1 => std::fs::write(&Rules, "x\n".repeat(40_000)).unwrap(),
            2 => std::fs::write(&Rules, b"hit.txt\n\xff\n").unwrap(),
            _ => std::fs::create_dir(&Rules).unwrap(),
        }
        let Workspace = Workspace::Open(Dir.path()).unwrap();
        let Result = Grep(&Workspace, json!({}));
        assert_eq!(Paths(&Result), ["a/hit.txt"], "{Name}");
        assert_eq!(Result["Skipped"], 1, "{Name}");
        assert_eq!(Result["Truncated"], true, "{Name}");
        // The rule file outside the walk is not read through the symlink.
        assert_eq!(Result["Ignored"], 0, "{Name}");
    }
}
#[test]
fn AWorkspaceWithoutIgnoreFilesKeepsTheBuiltInExclusions() {
    let Dir = tempfile::tempdir().unwrap();
    Tree(
        Dir.path(),
        &[
            ("target/debug/x", "needle\n"),
            ("node_modules/x", "needle\n"),
            ("src/main.rs", "needle\n"),
        ],
    );
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let Result = Grep(&Workspace, json!({}));
    assert_eq!(Paths(&Result), ["src/main.rs"]);
    assert_eq!(Result["Ignored"], 2);
}
