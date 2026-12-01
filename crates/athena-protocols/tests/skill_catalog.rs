use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, EditStrategy, SandboxMode,
    ToolExecutionContext,
};
use athena_protocols::customizations::{
    load, skill_tools, MAX_SKILL_PAGE_BYTES, MAX_SKILL_RESULT_BYTES,
};
use serde_json::{json, Value};
use tempfile::TempDir;

struct Deny;

#[async_trait]
impl ApprovalGate for Deny {
    async fn request_approval(&self, _: ApprovalRequest) -> Result<ApprovalDecision, AthenaError> {
        panic!("skill discovery and activation should not run commands or request approval");
    }
}

fn context(cwd: &Path) -> ToolExecutionContext {
    ToolExecutionContext {
        session_id: "catalog-session".into(),
        cwd: cwd.to_path_buf(),
        worktree_path: None,
        sandbox_mode: SandboxMode::Restricted,
        edit_strategy: EditStrategy::ApplyPatch,
        approval_gate: Arc::new(Deny),
    }
}

fn write_skill(root: &Path, directory: &str, name: &str, description: &str, body: &str) -> String {
    let path = root.join(directory).join("SKILL.md");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let text = format!("---\nname: {name}\ndescription: {description}\n---\n{body}");
    fs::write(path, &text).unwrap();
    text
}

#[tokio::test]
async fn thousand_skill_catalog_is_bounded_searchable_and_pages_to_final_utf8_instructions() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("repo");
    let nested = root.join("src");
    let global = temp.path().join("global");
    fs::create_dir_all(root.join(".git")).unwrap();
    fs::create_dir_all(&nested).unwrap();
    let oversized = format!(
        "{}final instruction: preserve Ω\n",
        "λ🙂漢字\n".repeat(12_000)
    );
    let mut full_text = String::new();
    for index in 0..1000 {
        let name = format!("skill-{index:04}");
        let text = write_skill(
            &root,
            &format!(".agents/skills/{name}"),
            &name,
            &format!("purpose {index:04}"),
            if index == 999 { &oversized } else { "body" },
        );
        if index == 999 {
            full_text = text;
        }
    }
    // Closest workspace discovery wins over root, declarations, and global.
    write_skill(
        &nested,
        ".agents/skills/winner",
        "skill-0001",
        "closest winner",
        "winning instructions",
    );
    write_skill(
        &root,
        "declared",
        "skill-0001",
        "declaration loser",
        "must not activate",
    );
    fs::write(root.join("skills.json"), r#"{"skills":["declared"]}"#).unwrap();
    write_skill(
        &global,
        ".agents/skills/global",
        "skill-0001",
        "global loser",
        "must not activate",
    );
    let bundle = load(&nested, Some(&global)).unwrap();
    assert_eq!(bundle.discovered_skills.len(), 1000);
    assert_eq!(bundle.discovered_skills[0].description, "closest winner");
    let tools = skill_tools(&bundle);
    let activate = &tools[0];
    let search = tools
        .iter()
        .find(|tool| tool.schema().name == "search_skills")
        .unwrap();
    let schema_bytes =
        serde_json::to_vec(&tools.iter().map(|tool| tool.schema()).collect::<Vec<_>>()).unwrap();
    assert!(
        schema_bytes.len() < 2000,
        "initial schemas: {} bytes",
        schema_bytes.len()
    );
    assert!(!String::from_utf8(schema_bytes.clone())
        .unwrap()
        .contains("skill-0999"));
    let one = skill_tools(&athena_contract::CustomizationBundle {
        discovered_skills: bundle.discovered_skills[..1].to_vec(),
        ..Default::default()
    });
    assert_eq!(
        schema_bytes,
        serde_json::to_vec(&one.iter().map(|tool| tool.schema()).collect::<Vec<_>>()).unwrap()
    );
    let ctx = context(&nested);
    let first: Value =
        serde_json::from_str(&search.execute(json!({}), &ctx).await.unwrap().output).unwrap();
    assert_eq!(first["skills"].as_array().unwrap().len(), 20);
    assert!(!first["skills"]
        .as_array()
        .unwrap()
        .iter()
        .any(|skill| skill["name"] == "skill-0999"));
    assert_eq!(first["next_call"]["name"], "search_skills");
    let mut page = first;
    let mut names = Vec::new();
    loop {
        for item in page["skills"].as_array().unwrap() {
            names.push(item["name"].as_str().unwrap().to_string());
        }
        if page["next_call"].is_null() {
            break;
        }
        let result = search
            .execute(page["next_call"]["arguments"].clone(), &ctx)
            .await
            .unwrap();
        assert!(result.output.len() <= MAX_SKILL_RESULT_BYTES);
        page = serde_json::from_str(&result.output).unwrap();
    }
    assert_eq!(names.len(), 1000);
    assert_eq!(names.iter().collect::<HashSet<_>>().len(), 1000);
    assert_eq!(
        names,
        bundle
            .discovered_skills
            .iter()
            .map(|s| s.name.clone())
            .collect::<Vec<_>>()
    );

    // A model can find the exact target without walking every catalog page.
    let found: Value = serde_json::from_str(
        &search
            .execute(json!({"query":"SKILL-0999"}), &ctx)
            .await
            .unwrap()
            .output,
    )
    .unwrap();
    assert_eq!(found["skills"].as_array().unwrap().len(), 1);
    assert_eq!(found["skills"][0]["name"], "skill-0999");
    let by_description: Value = serde_json::from_str(
        &search
            .execute(json!({"query":"purpose 0999"}), &ctx)
            .await
            .unwrap()
            .output,
    )
    .unwrap();
    assert_eq!(by_description["skills"][0]["name"], "skill-0999");
    let winner = activate
        .execute(json!({"name":"skill-0001"}), &ctx)
        .await
        .unwrap();
    assert!(winner.output.contains("winning instructions"));
    assert!(!winner.output.contains("must not activate"));

    let mut args = json!({"name":found["skills"][0]["name"],"max_bytes":4097});
    let mut actual = String::new();
    let mut page_count = 0;
    loop {
        let result = activate.execute(args, &ctx).await.unwrap();
        assert!(result.output.len() <= MAX_SKILL_RESULT_BYTES);
        page = serde_json::from_str(&result.output).unwrap();
        let content = page["content"].as_str().unwrap();
        assert!(content.len() <= 4097);
        assert!(content.len() <= MAX_SKILL_PAGE_BYTES);
        assert_eq!(page["offset"].as_u64().unwrap() as usize, actual.len());
        assert_eq!(page["page_bytes"].as_u64().unwrap() as usize, content.len());
        actual.push_str(content);
        page_count += 1;
        if page["next_call"].is_null() {
            break;
        }
        assert_eq!(page["next_call"]["name"], "activate_skill");
        args = page["next_call"]["arguments"].clone();
    }
    assert!(page_count > 20);
    assert_eq!(actual, full_text);
    assert!(page["content"]
        .as_str()
        .unwrap()
        .contains("final instruction: preserve Ω"));
    assert_eq!(page["has_more"], false);
    assert!(page["next_offset"].is_null());
    println!("1000 skills: {} initial schema bytes; search finds skill-0999 absent from first page; {page_count} activation pages retrieve final instruction", schema_bytes.len());
}

#[tokio::test]
async fn oversized_descriptions_are_searchable_but_catalog_results_stay_bounded() {
    let temp = TempDir::new().unwrap();
    fs::create_dir(temp.path().join(".git")).unwrap();
    write_skill(
        temp.path(),
        ".agents/skills/huge",
        "huge",
        &format!("{}needle-at-end", "🙂".repeat(12_000)),
        "body",
    );
    let tools = skill_tools(&load(temp.path(), None).unwrap());
    let search = &tools[1];
    let result = search
        .execute(json!({"query":"needle-at-end"}), &context(temp.path()))
        .await
        .unwrap();
    let page: Value = serde_json::from_str(&result.output).unwrap();
    assert_eq!(page["skills"][0]["name"], "huge");
    assert_eq!(page["skills"][0]["description_truncated"], true);
    assert!(page["skills"][0]["description"].as_str().unwrap().len() <= 512);
    assert!(result.output.len() < 1024);
}

#[tokio::test]
async fn activation_requires_an_exact_name_and_valid_bounded_page_arguments() {
    let temp = TempDir::new().unwrap();
    fs::create_dir(temp.path().join(".git")).unwrap();
    let text = write_skill(
        temp.path(),
        ".agents/skills/exact",
        "exact",
        "demo",
        "🙂final",
    );
    let tools = skill_tools(&load(temp.path(), None).unwrap());
    let ctx = context(temp.path());
    let continuation_byte = text.find('🙂').unwrap() + 1;
    for args in [
        json!({"name":"EXACT"}),
        json!({"name":"exac"}),
        json!({"name":"exact","offset":-1}),
        json!({"name":"exact","offset":text.len()+1}),
        json!({"name":"exact","offset":continuation_byte}),
        json!({"name":"exact","max_bytes":3}),
        json!({"name":"exact","max_bytes":MAX_SKILL_PAGE_BYTES+1}),
        json!({"name":"exact","offset":"20"}),
    ] {
        assert!(
            tools[0].execute(args.clone(), &ctx).await.is_err(),
            "{args}"
        );
    }
    for args in [
        json!({"limit":0}),
        json!({"limit":51}),
        json!({"offset":2}),
        json!({"offset":-1}),
        json!({"query":12}),
    ] {
        assert!(
            tools[1].execute(args.clone(), &ctx).await.is_err(),
            "{args}"
        );
    }
    let empty: Value = serde_json::from_str(
        &tools[1]
            .execute(json!({"query":"no-match"}), &ctx)
            .await
            .unwrap()
            .output,
    )
    .unwrap();
    assert_eq!(empty["skills"], json!([]));
    assert!(empty["next_call"].is_null());
}

#[tokio::test]
async fn activation_revalidates_canonical_path_after_discovery() {
    let temp = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();
    fs::create_dir(temp.path().join(".git")).unwrap();
    write_skill(
        temp.path(),
        ".agents/skills/safe",
        "safe",
        "demo",
        "original",
    );
    write_skill(
        outside.path(),
        "replacement",
        "safe",
        "demo",
        "outside must not be returned",
    );
    let tools = skill_tools(&load(temp.path(), None).unwrap());
    let original = temp.path().join(".agents/skills/safe");
    fs::rename(&original, temp.path().join(".agents/skills/moved")).unwrap();
    #[cfg(windows)]
    {
        let status = std::process::Command::new("cmd")
            .args(["/d", "/c", "mklink", "/J"])
            .arg(athena_protocols::paths::strip_verbatim_prefix(&original).to_string_lossy().replace('/', "\\"))
            .arg(athena_protocols::paths::strip_verbatim_prefix(&outside.path().join("replacement")).to_string_lossy().replace('/', "\\"))
            .output()
            .unwrap();
        assert!(
            status.status.success(),
            "test requires an unprivileged directory junction: {}",
            String::from_utf8_lossy(&status.stderr)
        );
    }
    #[cfg(unix)]
    std::os::unix::fs::symlink(outside.path().join("replacement"), &original).unwrap();
    let error = tools[0]
        .execute(json!({"name":"safe"}), &context(temp.path()))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("path changed after discovery"),
        "{error}"
    );
    #[cfg(windows)]
    fs::remove_dir(&original).unwrap();
    #[cfg(unix)]
    fs::remove_file(&original).unwrap();
}
