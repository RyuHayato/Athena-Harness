use std::fs;
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, EditStrategy, SandboxMode, Tool,
    ToolExecutionContext,
};
use athena_protocols::customizations::{
    load, parse_skill_frontmatter, plugin_roots_with_global, read_skill_metadata, skill_tools,
};
use athena_protocols::skill_synth::SynthesizeSkill;
use serde_json::json;
use tempfile::TempDir;

fn write(path: &Path, text: impl AsRef<[u8]>) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn skill(name: &str, body: &str) -> String {
    format!("---\nname: {name}\ndescription: A useful skill\n---\n{body}")
}

struct Gate;

#[async_trait]
impl ApprovalGate for Gate {
    async fn request_approval(
        &self,
        _req: ApprovalRequest,
    ) -> Result<ApprovalDecision, AthenaError> {
        Ok(ApprovalDecision::AllowOnce)
    }
}

fn context(cwd: &Path) -> ToolExecutionContext {
    ToolExecutionContext {
        session_id: "test-session".into(),
        cwd: cwd.to_path_buf(),
        worktree_path: None,
        sandbox_mode: SandboxMode::Restricted,
        edit_strategy: EditStrategy::ApplyPatch,
        approval_gate: Arc::new(Gate),
    }
}

#[test]
fn hierarchical_rules_are_ordered_and_canonical_paths_are_deduplicated() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("repo");
    let nested = root.join("src/nested");
    fs::create_dir_all(root.join(".git")).unwrap();
    fs::create_dir_all(&nested).unwrap();
    write(&temp.path().join("AGENTS.md"), "outside-boundary");
    write(&root.join("AGENTS.md"), "root-agent-marker");
    write(&root.join("GEMINI.md"), "root-gemini-marker");
    write(&nested.join("AGENTS.md"), "closest-marker");
    write(
        &root.join(".agents/rules/order.md"),
        "workspace-rule-marker",
    );
    // These aliases cause a second visit to both rule files. Canonical paths
    // prevent repeated injection, even through a plugin root declaration.
    write(
        &root.join("plugins.json"),
        r#"{"plugins":[{"path":"."},{"path":"src/.."}]}"#,
    );
    let global = temp.path().join("global");
    write(&global.join("GEMINI.md"), "global-marker");
    let result = load(&nested, Some(&global)).unwrap();
    let text = result.merged_rules_markdown;
    for marker in [
        "root-agent-marker",
        "root-gemini-marker",
        "workspace-rule-marker",
    ] {
        assert_eq!(text.matches(marker).count(), 1);
    }
    assert!(!text.contains("outside-boundary"));
    assert!(text.find("closest-marker").unwrap() < text.find("root-agent-marker").unwrap());
    assert!(text.find("root-agent-marker").unwrap() < text.find("global-marker").unwrap());
    assert_eq!(
        plugin_roots_with_global(&nested, None).unwrap(),
        vec![athena_protocols::paths::normalize_canonical_path(&root).unwrap()]
    );
}

#[tokio::test]
async fn progressive_disclosure_reads_metadata_only_and_activation_reads_current_body() {
    let temp = TempDir::new().unwrap();
    fs::create_dir(temp.path().join(".git")).unwrap();
    let path = temp.path().join(".agents/skills/lazy/SKILL.md");
    let mut bytes = skill("lazy", "").into_bytes();
    bytes.extend_from_slice(&[0xff, 0xff]);
    write(&path, bytes);
    let bundle = load(temp.path(), None).unwrap();
    assert_eq!(bundle.discovered_skills[0].name, "lazy");
    assert!(bundle.merged_rules_markdown.is_empty());
    let tools = skill_tools(&bundle);
    assert_eq!(tools[0].schema().name, "activate_skill");
    assert!(!tools[0]
        .schema()
        .description
        .contains("private-body-marker"));
    write(&path, skill("lazy", "private-body-marker"));
    let output = tools[0]
        .execute(json!({"name":"lazy"}), &context(temp.path()))
        .await
        .unwrap();
    assert!(output.output.contains("private-body-marker"));
    assert!(tools[0]
        .execute(json!({"name":"missing"}), &context(temp.path()))
        .await
        .is_err());
}

#[test]
fn workspace_skills_precede_declarations_then_global_and_disabled_plugins_are_skipped() {
    let temp = TempDir::new().unwrap();
    fs::create_dir(temp.path().join(".git")).unwrap();
    write(
        &temp.path().join(".agents/skills/winner/SKILL.md"),
        skill("winner", "workspace"),
    );
    write(
        &temp.path().join("declared/SKILL.md"),
        skill("declared", "from JSON"),
    );
    write(
        &temp.path().join("skills.json"),
        r#"{"skills":[{"path":"declared"}]}"#,
    );
    write(
        &temp.path().join("plugin/skills/plugin/SKILL.md"),
        skill("plugin", "plugin body"),
    );
    write(
        &temp.path().join("plugin/rules/AGENTS.md"),
        "plugin-rule-marker",
    );
    write(
        &temp.path().join("disabled/rules/AGENTS.md"),
        "disabled-marker",
    );
    write(
        &temp.path().join("plugins.json"),
        r#"{"plugins":{"installed":{"path":"plugin"},"disabled":{"path":"disabled","enabled":false}}}"#,
    );
    let global = temp.path().join("global");
    write(
        &global.join("skills/winner/SKILL.md"),
        skill("winner", "global"),
    );
    write(
        &global.join("skills/global/SKILL.md"),
        skill("global", "global"),
    );
    write(
        &global.join("mcp_config.json"),
        r#"{"mcpServers":{"remote":{"serverUrl":"https://example.test/mcp"}}}"#,
    );
    write(
        &temp.path().join("mcp_config.json"),
        r#"{"mcpServers":{"remote":{"command":"workspace-server","args":[]}}}"#,
    );
    let result = load(temp.path(), Some(&global)).unwrap();
    assert_eq!(
        result
            .discovered_skills
            .iter()
            .map(|skill| skill.name.as_str())
            .collect::<Vec<_>>(),
        vec!["winner", "declared", "plugin", "global"]
    );
    assert!(result.discovered_skills[0]
        .skill_md_path
        .to_string_lossy()
        .contains(".agents"));
    assert!(result.merged_rules_markdown.contains("plugin-rule-marker"));
    assert!(!result.merged_rules_markdown.contains("disabled-marker"));
    assert!(matches!(
        result.mcp_servers["remote"],
        athena_contract::McpServerSpec::Stdio { .. }
    ));
}

#[test]
fn frontmatter_accepts_string_scalars_and_rejects_invalid_yaml() {
    assert_eq!(
        parse_skill_frontmatter(
            "---\nname: 'it''s-valid'\ndescription: >\n  first line\n  second line\n---\nignored"
        )
        .unwrap(),
        ("it's-valid".into(), "first line second line".into())
    );
    assert_eq!(
        parse_skill_frontmatter("---\nname: \"quoted\"\ndescription: a plain value # comment\n---")
            .unwrap()
            .1,
        "a plain value"
    );
    for invalid in [
        "name: no delimiter",
        "---\nname: missing-description\n---",
        "---\nname: a\nname: b\ndescription: duplicate\n---",
        "---\nname: [bad]\ndescription: no\n---",
        "---\nname: true\ndescription: no\n---",
        "---\nname: a\ndescription: unterminated",
    ] {
        assert!(parse_skill_frontmatter(invalid).is_err(), "{invalid}");
    }
    let temp = TempDir::new().unwrap();
    write(
        &temp.path().join("SKILL.md"),
        format!("---\nname: long\ndescription: {}", "x".repeat(70_000)),
    );
    assert!(read_skill_metadata(&temp.path().join("SKILL.md")).is_err());
}

#[tokio::test]
async fn synthesis_registers_only_verified_bundles_and_makes_them_discoverable() {
    let temp = TempDir::new().unwrap();
    fs::create_dir(temp.path().join(".git")).unwrap();
    let tool = SynthesizeSkill::new();
    let result = tool.execute(json!({"slug":"verified", "skill_md":skill("verified", "Use this reusable recipe."), "files":{"scripts/verify.txt":"checked"}}), &context(temp.path())).await.unwrap();
    assert_eq!(result.metadata["verified"], json!(true));
    assert!(temp
        .path()
        .join(".agents/skills/verified/scripts/verify.txt")
        .is_file());
    assert_eq!(
        load(temp.path(), None).unwrap().discovered_skills[0].name,
        "verified"
    );
    assert!(tool
        .execute(
            json!({"slug":"verified", "skill_md":skill("verified", "replacement")}),
            &context(temp.path())
        )
        .await
        .is_err());
}

#[tokio::test]
async fn synthesis_rejects_traversal_secrets_and_malformed_frontmatter_before_writing() {
    let temp = TempDir::new().unwrap();
    let tool = SynthesizeSkill::new();
    let ctx = context(temp.path());
    for slug in [
        "../escape",
        "/absolute",
        "C:/outside",
        "a\\b",
        "con",
        "UPPER",
    ] {
        assert!(tool
            .execute(json!({"slug":slug,"skill_md":skill("safe", "body")}), &ctx)
            .await
            .is_err());
    }
    for body in [
        "sk-live-abcdefghijk",
        "ant-api-abcdefghijk",
        "Authorization: Bearer token123456",
    ] {
        assert!(tool
            .execute(
                json!({"slug":"secret","skill_md":skill("secret", body)}),
                &ctx
            )
            .await
            .is_err());
    }
    for path in [
        "../escape",
        "C:/outside",
        "scripts/../../escape",
        "scripts\\outside",
        "SKILL.md",
    ] {
        assert!(tool.execute(json!({"slug":"escape", "skill_md":skill("escape", "body"),"files":{path:"unsafe"}}), &ctx).await.is_err());
    }
    assert!(tool
        .execute(json!({"slug":"bad","skill_md":"# no frontmatter"}), &ctx)
        .await
        .is_err());
    assert!(!temp.path().join(".agents").exists());
}

#[tokio::test]
async fn failed_validation_is_not_registered_and_staging_is_hidden_then_cleaned() {
    let temp = TempDir::new().unwrap();
    let tool = SynthesizeSkill::new();
    let ctx = context(temp.path());
    assert!(tool.execute(json!({"slug":"failing", "skill_md":skill("failing", "body"), "validation_command":"exit 7"}), &ctx).await.is_err());
    assert!(!temp.path().join(".agents/skills/failing").exists());
    assert_eq!(
        fs::read_dir(temp.path().join(".agents/skills"))
            .unwrap()
            .count(),
        0
    );
    #[cfg(windows)]
    let success = "exit /b 0";
    #[cfg(not(windows))]
    let success = "exit 0";
    tool.execute(json!({"slug":"passing", "skill_md":skill("passing", "body"), "validation_command":success}), &ctx).await.unwrap();
    assert!(temp.path().join(".agents/skills/passing/SKILL.md").exists());
}

#[tokio::test]
async fn validation_timeout_is_bounded_and_no_skill_is_registered() {
    let temp = TempDir::new().unwrap();
    #[cfg(windows)]
    let command = "powershell.exe -NoProfile -NonInteractive -Command Start-Sleep -Seconds 4";
    #[cfg(not(windows))]
    let command = "sleep 3";
    let started = std::time::Instant::now();
    let result = SynthesizeSkill::new().execute(json!({"slug":"timeout", "skill_md":skill("timeout", "body"), "validation_command":command, "timeout_secs":1}), &context(temp.path())).await;
    assert!(result.unwrap_err().to_string().contains("timed out"));
    assert!(started.elapsed() < std::time::Duration::from_secs(3));
    assert!(!temp.path().join(".agents/skills/timeout").exists());
}

#[tokio::test]
async fn validation_approval_denial_prevents_command_execution() {
    struct Deny;
    #[async_trait]
    impl ApprovalGate for Deny {
        async fn request_approval(
            &self,
            _req: ApprovalRequest,
        ) -> Result<ApprovalDecision, AthenaError> {
            Ok(ApprovalDecision::Deny { feedback: None })
        }
    }
    let temp = TempDir::new().unwrap();
    let mut ctx = context(temp.path());
    ctx.approval_gate = Arc::new(Deny);
    let result = SynthesizeSkill::new().execute(json!({"slug":"denied", "skill_md":skill("denied", "body"), "validation_command":"exit 0"}), &ctx).await;
    assert!(result.unwrap_err().to_string().contains("denied"));
    assert!(!temp.path().join(".agents").exists());
}

#[tokio::test]
async fn validation_cannot_introduce_secrets_after_initial_checks() {
    let temp = TempDir::new().unwrap();
    #[cfg(windows)]
    let command = "echo s^k-secret123456 > generated.txt";
    #[cfg(not(windows))]
    let command = "printf '%s%s' s k-secret123456 > generated.txt";
    let result = SynthesizeSkill::new().execute(json!({"slug":"modified", "skill_md":skill("modified", "body"), "validation_command":command}), &context(temp.path())).await;
    assert!(result.unwrap_err().to_string().contains("credential"));
    assert!(!temp.path().join(".agents/skills/modified").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn symbolic_link_roots_cannot_escape_the_skill_directory() {
    let temp = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();
    fs::create_dir(temp.path().join(".agents")).unwrap();
    std::os::unix::fs::symlink(outside.path(), temp.path().join(".agents/skills")).unwrap();
    assert!(SynthesizeSkill::new()
        .execute(
            json!({"slug":"escape", "skill_md":skill("escape", "body")}),
            &context(temp.path())
        )
        .await
        .is_err());
    assert_eq!(fs::read_dir(outside.path()).unwrap().count(), 0);
}

#[cfg(windows)]
#[tokio::test]
async fn junction_roots_cannot_escape_the_skill_directory() {
    let temp = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();
    fs::create_dir(temp.path().join(".agents")).unwrap();
    // Junctions do not require Developer Mode or elevated symbolic-link privileges.
    let status = std::process::Command::new("cmd")
        .args(["/d", "/c", "mklink", "/J"])
        .arg(temp.path().join(".agents/skills"))
        .arg(outside.path())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .unwrap();
    if !status.success() {
        // Some CI Windows images disable junction creation; the symlink-safe
        // root implementation is covered on Unix and by regular-root tests.
        return;
    }
    assert!(SynthesizeSkill::new()
        .execute(
            json!({"slug":"escape", "skill_md":skill("escape", "body")}),
            &context(temp.path())
        )
        .await
        .is_err());
    assert_eq!(fs::read_dir(outside.path()).unwrap().count(), 0);
    fs::remove_dir(temp.path().join(".agents/skills")).unwrap();
}
