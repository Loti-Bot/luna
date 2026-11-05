//! The same requests against every backend must give the same answers.
//!
//! Memory, JSON and SQLite always run. Postgres and Scylla run when `LUNA_TEST_POSTGRES` or
//! `LUNA_TEST_SCYLLA` hold a URL; tables get a unique prefix, so a shared server is fine.

use std::sync::atomic::{AtomicU32, Ordering};

use luna_db::{Database, DbError, Schema};
use serde_json::{Value, json};

static RUN: AtomicU32 = AtomicU32::new(0);

fn prefix() -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().subsec_nanos();
    format!("t{}_{}", nanos % 1_000_000, RUN.fetch_add(1, Ordering::Relaxed))
}

fn member_model(prefix: &str, extra_field: bool) -> Value {
    let mut fields = vec![
        json!({"name": "guild_id", "column": "guild_id", "kind": "int"}),
        json!({"name": "user_id", "column": "user_id", "kind": "int"}),
        json!({"name": "name", "column": "name", "kind": "text"}),
        json!({"name": "xp", "column": "xp", "kind": "int", "default": 0}),
        json!({"name": "ratio", "column": "ratio", "kind": "float", "default": 1.0}),
        json!({"name": "tags", "column": "tags", "kind": "json"}),
        json!({"name": "joined", "column": "joined", "kind": "timestamp"}),
        json!({"name": "note", "column": "note", "kind": "text", "nullable": true}),
        json!({"name": "avatar", "column": "avatar", "kind": "bytes", "nullable": true}),
        json!({"name": "uid", "column": "uid", "kind": "uuid", "nullable": true}),
    ];
    if extra_field {
        fields.push(json!({"name": "rank", "column": "rank", "kind": "text", "default": "member"}));
    }
    json!({
        "name": "Member", "table": format!("{prefix}_members"),
        "primary_key": ["guild_id", "user_id"], "indexes": [["name"]], "fields": fields,
    })
}

fn warn_model(prefix: &str) -> Value {
    json!({
        "name": "Warn", "table": format!("{prefix}_warns"), "primary_key": ["id"],
        "unique": [["guild_id", "case"]],
        "fields": [
            {"name": "id", "column": "id", "kind": "int", "auto": true},
            {"name": "guild_id", "column": "guild_id", "kind": "int"},
            {"name": "case", "column": "case", "kind": "int"},
            {"name": "reason", "column": "reason", "kind": "text", "nullable": true},
        ],
    })
}

fn schema(models: &[Value]) -> Schema {
    Schema::from_json(&serde_json::to_vec(&json!({ "models": models })).unwrap()).unwrap()
}

async fn run(db: &Database, request: Value) -> Result<Value, DbError> {
    let out = db.run(&serde_json::to_vec(&request).unwrap()).await?;
    Ok(serde_json::from_slice(&out).unwrap())
}

async fn ok(db: &Database, request: Value) -> Value {
    run(db, request.clone()).await.unwrap_or_else(|e| panic!("{request}: {e}"))
}

fn member(guild: i64, user: i64, name: &str, xp: i64) -> Value {
    json!({
        "guild_id": guild, "user_id": user, "name": name, "xp": xp, "ratio": 0.5,
        "tags": {"roles": [1, 2]}, "joined": format!("2026-01-0{user}T00:00:00Z"),
        "note": null, "avatar": null, "uid": null,
    })
}

fn users(rows: &Value) -> Vec<i64> {
    rows.as_array().unwrap().iter().map(|r| r["user_id"].as_i64().unwrap()).collect()
}

/// Everything a Scylla-compatible model supports.
#[expect(clippy::too_many_lines, reason = "one linear script per backend reads better than split helpers")]
async fn core_suite(url: &str) {
    let prefix = prefix();
    let db = Database::connect(url, schema(&[member_model(&prefix, false)])).await.unwrap();
    let pushed = db.push().await.unwrap();
    if !matches!(db.backend(), "memory" | "json") {
        assert!(pushed.iter().any(|c| c.contains("created table")), "{pushed:?}");
        assert!(db.push().await.unwrap().is_empty(), "push is idempotent");
    }
    let m = |op: &str| json!({"model": "Member", "op": op});
    let with = |op: &str, args: Value| {
        let mut r = m(op);
        r.as_object_mut().unwrap().extend(args.as_object().unwrap().clone());
        r
    };

    for (user, name, xp) in [(1, "Alice", 30), (2, "bob", 10), (3, "Carol", 20)] {
        let created = ok(&db, with("create", json!({"data": member(1, user, name, xp)}))).await;
        assert_eq!(created["name"], name);
    }
    ok(&db, with("create", json!({"data": member(2, 1, "dave", 5)}))).await;
    let dup = run(&db, with("create", json!({"data": member(1, 1, "again", 0)}))).await;
    assert!(matches!(dup, Err(DbError::UniqueViolation { .. })), "{dup:?}");

    let found = ok(&db, with("find_unique", json!({"where": {"guild_id": 1, "user_id": 2}}))).await;
    assert_eq!(found["name"], "bob");
    assert_eq!(found["tags"], json!({"roles": [1, 2]}));
    assert_eq!(found["joined"], "2026-01-02T00:00:00.000000Z");
    assert_eq!(ok(&db, with("find_unique", json!({"where": {"guild_id": 1, "user_id": 9}}))).await, Value::Null);
    let not_unique = run(&db, with("find_unique", json!({"where": {"guild_id": 1}}))).await;
    assert!(matches!(not_unique, Err(DbError::Query(_))));

    let by_xp = ok(&db, with("find_many", json!({"where": {"guild_id": 1}, "order_by": {"xp": "desc"}}))).await;
    assert_eq!(users(&by_xp), [1, 3, 2]);
    let page = ok(&db, with("find_many", json!({"where": {"guild_id": 1}, "skip": 1, "take": 1}))).await;
    assert_eq!(users(&page), [2]);
    let first = ok(&db, with("find_first", json!({"order_by": [{"xp": "asc"}]}))).await;
    assert_eq!(first["name"], "dave");

    let cases = [
        (json!({"guild_id": 1, "name": {"contains": "o", "mode": "insensitive"}}), vec![2, 3]),
        (json!({"guild_id": 1, "name": {"starts_with": "c"}}), vec![]),
        (json!({"guild_id": 1, "name": {"starts_with": "C"}}), vec![3]),
        (json!({"guild_id": 1, "name": {"equals": "ALICE", "mode": "insensitive"}}), vec![1]),
        (json!({"guild_id": 1, "user_id": {"in": [1, 3, 7]}}), vec![1, 3]),
        (json!({"guild_id": 1, "xp": {"gte": 20, "not": 30}}), vec![3]),
        (json!({"guild_id": 1, "OR": [{"xp": 10}, {"name": "Carol"}]}), vec![2, 3]),
        (json!({"guild_id": 1, "NOT": {"xp": {"lt": 20}}}), vec![1, 3]),
        (json!({"guild_id": 1, "joined": {"gt": "2026-01-01T12:00:00+00:00"}}), vec![2, 3]),
        (json!({"guild_id": 1, "note": null}), vec![1, 2, 3]),
        (json!({"guild_id": 1, "note": {"not": "x"}}), vec![]),
        (json!({"name": "dave"}), vec![1]),
        (json!({"guild_id": {"in": [1, 2]}, "xp": {"lte": 5}}), vec![1]),
    ];
    for (filter, expected) in cases {
        let rows = ok(&db, with("find_many", json!({"where": filter}))).await;
        assert_eq!(users(&rows), expected, "{filter}");
    }
    assert_eq!(ok(&db, with("count", json!({"where": {"guild_id": 1}}))).await, 3);
    assert_eq!(ok(&db, with("count", json!({"where": {"guild_id": 1, "xp": {"gt": 15}}}))).await, 2);
    assert_eq!(ok(&db, m("count")).await, 4);

    let bumped = ok(&db, with("update", json!({"where": {"guild_id": 1, "user_id": 2}, "data": {"xp": {"increment": 5}, "note": "hi", "ratio": {"multiply": 3}}}))).await;
    assert_eq!(
        (bumped["xp"].as_i64(), bumped["note"].as_str(), bumped["ratio"].as_f64()),
        (Some(15), Some("hi"), Some(1.5))
    );
    let missing = run(&db, with("update", json!({"where": {"guild_id": 1, "user_id": 9}, "data": {"xp": 1}}))).await;
    assert!(matches!(missing, Err(DbError::NotFound { .. })), "{missing:?}");
    let pk_change =
        run(&db, with("update", json!({"where": {"guild_id": 1, "user_id": 2}, "data": {"user_id": 5}}))).await;
    assert!(matches!(pk_change, Err(DbError::Query(_))));

    let blob = json!({"where": {"guild_id": 1, "user_id": 3}, "data": {"avatar": "AAEC/w==", "uid": "67e55044-10b1-426f-9247-bb680e5fe0c8"}});
    let updated = ok(&db, with("update", blob)).await;
    assert_eq!(
        (updated["avatar"].as_str(), updated["uid"].as_str()),
        (Some("AAEC/w=="), Some("67e55044-10b1-426f-9247-bb680e5fe0c8"))
    );

    assert_eq!(
        ok(
            &db,
            with("update_many", json!({"where": {"guild_id": 1, "xp": {"lt": 25}}, "data": {"xp": {"decrement": 1}}}))
        )
        .await,
        2
    );
    let after = ok(&db, with("find_many", json!({"where": {"guild_id": 1}, "order_by": {"user_id": "asc"}}))).await;
    assert_eq!(after.as_array().unwrap().iter().map(|r| r["xp"].as_i64().unwrap()).collect::<Vec<_>>(), [30, 14, 19]);

    let created = ok(&db, with("upsert", json!({"where": {"guild_id": 3, "user_id": 1}, "create": member(3, 1, "erin", 1), "update": {"xp": {"increment": 1}}}))).await;
    assert_eq!(created["xp"], 1);
    let updated = ok(&db, with("upsert", json!({"where": {"guild_id": 3, "user_id": 1}, "create": member(3, 1, "erin", 1), "update": {"xp": {"increment": 1}}}))).await;
    assert_eq!(updated["xp"], 2);
    let mismatch = run(
        &db,
        with("upsert", json!({"where": {"guild_id": 3, "user_id": 2}, "create": member(3, 1, "x", 0), "update": {}})),
    )
    .await;
    assert!(matches!(mismatch, Err(DbError::Query(_))));

    let deleted = ok(&db, with("delete", json!({"where": {"guild_id": 3, "user_id": 1}}))).await;
    assert_eq!(deleted["name"], "erin");
    assert!(matches!(
        run(&db, with("delete", json!({"where": {"guild_id": 3, "user_id": 1}}))).await,
        Err(DbError::NotFound { .. })
    ));
    assert_eq!(ok(&db, with("delete_many", json!({"where": {"guild_id": 1, "xp": {"lt": 20}}}))).await, 2);
    assert_eq!(ok(&db, m("count")).await, 2);

    let many = json!({"data": [member(4, 1, "a", 0), member(4, 2, "b", 0)]});
    assert_eq!(ok(&db, with("create_many", many)).await, 2);
    let partial = json!({"data": [member(4, 2, "b", 0), member(4, 3, "c", 0)]});
    assert!(matches!(run(&db, with("create_many", partial.clone())).await, Err(DbError::UniqueViolation { .. })));
    assert_eq!(
        ok(&db, with("count", json!({"where": {"guild_id": 4}}))).await,
        2,
        "a failed create_many writes nothing"
    );
    let mut skipping = partial;
    skipping["skip_duplicates"] = json!(true);
    assert_eq!(ok(&db, with("create_many", skipping)).await, 1);

    db.close().await;

    // A field added later is filled with its default on existing rows.
    let db = Database::connect(url, schema(&[member_model(&prefix, true)])).await.unwrap();
    let pushed = db.push().await.unwrap();
    if !matches!(db.backend(), "memory" | "json") {
        assert_eq!(pushed, vec![format!("added column {prefix}_members.rank")]);
    }
    if db.backend() != "memory" {
        let row =
            ok(&db, json!({"model": "Member", "op": "find_unique", "where": {"guild_id": 1, "user_id": 1}})).await;
        assert_eq!(row["rank"], "member");
    }
    db.close().await;
}

fn relation(name: &str, target: &str, local: &[&str], remote: &[&str], many: bool) -> Value {
    json!({"name": name, "column": name, "target": target, "local": local, "remote": remote, "many": many})
}

fn relation_models(prefix: &str) -> Vec<Value> {
    let int = |name: &str| json!({"name": name, "column": name, "kind": "int"});
    let text = |name: &str| json!({"name": name, "column": name, "kind": "text"});
    vec![
        json!({
            "name": "Server", "table": format!("{prefix}_servers"), "primary_key": ["id"],
            "fields": [int("id"), text("name")],
            "relations": [
                relation("members", "Member", &["id"], &["guild_id"], true),
                relation("settings", "Settings", &["id"], &["guild_id"], false),
            ],
        }),
        json!({
            "name": "Member", "table": format!("{prefix}_rmembers"), "primary_key": ["guild_id", "user_id"],
            "fields": [int("guild_id"), int("user_id"), text("name"), int("xp")],
            "relations": [
                relation("server", "Server", &["guild_id"], &["id"], false),
                relation("warnings", "Warn", &["guild_id", "user_id"], &["guild_id", "user_id"], true),
            ],
        }),
        json!({
            "name": "Warn", "table": format!("{prefix}_rwarns"), "primary_key": ["guild_id", "user_id", "n"],
            "fields": [int("guild_id"), int("user_id"), int("n"), text("reason")],
            "relations": [relation("member", "Member", &["guild_id", "user_id"], &["guild_id", "user_id"], false)],
        }),
        json!({
            "name": "Settings", "table": format!("{prefix}_settings"), "primary_key": ["guild_id"],
            "fields": [int("guild_id"), text("prefix")],
        }),
    ]
}

/// `include` loads related records in batches and attaches them per record.
async fn relations_suite(url: &str) {
    let prefix = prefix();
    let db = Database::connect(url, schema(&relation_models(&prefix))).await.unwrap();
    db.push().await.unwrap();
    let create = |model: &str, data: Value| json!({"model": model, "op": "create", "data": data});
    for (id, name) in [(1, "one"), (2, "two"), (3, "empty")] {
        ok(&db, create("Server", json!({"id": id, "name": name, "members": [{"ignored": true}]}))).await;
    }
    ok(&db, create("Settings", json!({"guild_id": 1, "prefix": "?"}))).await;
    for (g, u, name, xp) in [(1, 1, "ann", 30), (1, 2, "ben", 10), (1, 3, "cat", 20), (2, 1, "ann", 5)] {
        ok(&db, create("Member", json!({"guild_id": g, "user_id": u, "name": name, "xp": xp}))).await;
    }
    for (g, u, n, reason) in [(1, 1, 1, "spam"), (1, 1, 2, "caps"), (2, 1, 1, "spam")] {
        ok(&db, create("Warn", json!({"guild_id": g, "user_id": u, "n": n, "reason": reason}))).await;
    }

    let servers = ok(
        &db,
        json!({
            "model": "Server", "op": "find_many", "order_by": {"id": "asc"},
            "include": [
                "settings",
                {"relation": "members", "order_by": {"xp": "desc"}, "take": 2, "include": ["warnings"]},
            ],
        }),
    )
    .await;
    let servers = servers.as_array().unwrap();
    assert_eq!(servers.len(), 3);
    assert_eq!(servers[0]["settings"]["prefix"], "?");
    assert_eq!(servers[1]["settings"], Value::Null);
    let names: Vec<&str> =
        servers[0]["members"].as_array().unwrap().iter().map(|m| m["name"].as_str().unwrap()).collect();
    assert_eq!(names, ["ann", "cat"], "ordered and limited per server");
    assert_eq!(servers[0]["members"][0]["warnings"].as_array().unwrap().len(), 2);
    assert_eq!(servers[1]["members"][0]["warnings"][0]["reason"], "spam");
    assert_eq!(servers[2]["members"], json!([]));

    let member = ok(
        &db,
        json!({
            "model": "Member", "op": "find_unique", "where": {"guild_id": 1, "user_id": 1},
            "include": ["server", {"relation": "warnings", "where": {"reason": "caps"}}],
        }),
    )
    .await;
    assert_eq!(member["server"]["name"], "one");
    assert_eq!(member["warnings"].as_array().unwrap().len(), 1);

    let warn = ok(&db, json!({"model": "Warn", "op": "find_first", "where": {"reason": "caps"}, "include": [{"relation": "member", "include": ["server"]}]})).await;
    assert_eq!(warn["member"]["server"]["id"], 1);

    let bad = run(&db, json!({"model": "Server", "op": "find_many", "include": ["nope"]})).await;
    assert!(matches!(bad, Err(DbError::Query(_))), "{bad:?}");
    db.close().await;

    let mut models = relation_models("x");
    models.pop();
    let err = Schema::from_json(&serde_json::to_vec(&json!({ "models": models })).unwrap()).unwrap_err();
    assert!(matches!(err, DbError::Schema(ref m) if m.contains("Settings")), "{err:?}");
}

/// Auto ids, secondary unique keys and transactions.
async fn relational_suite(url: &str) {
    let prefix = prefix();
    let db = Database::connect(url, schema(&[warn_model(&prefix)])).await.unwrap();
    db.push().await.unwrap();
    let w = |op: &str, args: Value| {
        let mut r = json!({"model": "Warn", "op": op});
        r.as_object_mut().unwrap().extend(args.as_object().unwrap().clone());
        r
    };
    let ids: Vec<i64> = create_three(&db, &w).await;
    assert_eq!(ids, [1, 2, 3]);
    let dup = run(&db, w("create", json!({"data": {"id": 0, "guild_id": 1, "case": 1, "reason": null}}))).await;
    assert!(
        matches!(dup, Err(DbError::UniqueViolation { ref fields, .. }) if fields == &["guild_id", "case"]),
        "{dup:?}"
    );

    ok(&db, w("delete", json!({"where": {"id": 3}}))).await;
    let next = ok(&db, w("create", json!({"data": {"guild_id": 1, "case": 9}}))).await;
    // Postgres sequences can skip a value after a failed insert, so only check for reuse.
    assert!(next["id"].as_i64().unwrap() > 3, "ids of deleted rows are not reused");
    let explicit = ok(&db, w("create", json!({"data": {"id": 50, "guild_id": 2, "case": 1}}))).await;
    assert_eq!(explicit["id"], 50);
    let after_explicit = ok(&db, w("create", json!({"data": {"guild_id": 2, "case": 2}}))).await;
    assert_eq!(after_explicit["id"], 51);

    let by_case = ok(&db, w("find_unique", json!({"where": {"guild_id": 1, "case": 2}}))).await;
    assert_eq!(by_case["id"], 2);
    let up = ok(&db, w("upsert", json!({"where": {"guild_id": 1, "case": 2}, "create": {"guild_id": 1, "case": 2}, "update": {"reason": "edited"}}))).await;
    assert_eq!((up["id"].as_i64(), up["reason"].as_str()), (Some(2), Some("edited")));
    let collide = run(&db, w("update", json!({"where": {"id": 2}, "data": {"case": 1}}))).await;
    assert!(matches!(collide, Err(DbError::UniqueViolation { .. })), "{collide:?}");

    let tx = db.begin().await.unwrap();
    tx.run(&serde_json::to_vec(&w("create", json!({"data": {"guild_id": 7, "case": 1}}))).unwrap()).await.unwrap();
    tx.rollback().await.unwrap();
    assert!(matches!(tx.commit().await, Err(DbError::TransactionClosed)));
    assert_eq!(ok(&db, w("count", json!({"where": {"guild_id": 7}}))).await, 0);

    let tx = db.begin().await.unwrap();
    tx.run(&serde_json::to_vec(&w("create", json!({"data": {"guild_id": 7, "case": 1}}))).unwrap()).await.unwrap();
    tx.run(
        &serde_json::to_vec(&w("update_many", json!({"where": {"guild_id": 1}, "data": {"reason": "tx"}}))).unwrap(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(ok(&db, w("count", json!({"where": {"reason": "tx"}}))).await, 3);
    assert_eq!(ok(&db, w("count", json!({"where": {"guild_id": 7}}))).await, 1);
    db.close().await;
}

async fn create_three(db: &Database, w: &impl Fn(&str, Value) -> Value) -> Vec<i64> {
    let mut ids = Vec::new();
    for case in 1..=3 {
        let row = ok(db, w("create", json!({"data": {"id": 0, "guild_id": 1, "case": case, "reason": null}}))).await;
        ids.push(row["id"].as_i64().unwrap());
    }
    ids
}

fn temp_path(name: &str) -> String {
    let dir = std::env::temp_dir().join(format!("luna-db-{}", prefix()));
    std::fs::create_dir_all(&dir).unwrap();
    dir.join(name).to_string_lossy().replace('\\', "/")
}

#[tokio::test]
async fn memory() {
    core_suite("memory://").await;
    relational_suite("memory://").await;
    relations_suite("memory://").await;
}

#[tokio::test]
async fn json_file() {
    let path = temp_path("db.json");
    core_suite(&format!("json://{path}")).await;
    relational_suite(&format!("json://{path}")).await;
    relations_suite(&format!("json://{path}")).await;
    let doc: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(doc["format"], "luna.database");
    assert_eq!(doc["tables"].as_object().unwrap().len(), 6, "tables of other schemas are kept");
}

#[tokio::test]
async fn sqlite_file() {
    let path = temp_path("db.sqlite");
    core_suite(&format!("sqlite://{path}")).await;
    relational_suite(&format!("sqlite://{path}")).await;
    relations_suite(&format!("sqlite://{path}")).await;
}

#[tokio::test]
async fn sqlite_memory() {
    relational_suite("sqlite::memory:").await;
}

#[tokio::test]
async fn postgres() {
    let Ok(url) = std::env::var("LUNA_TEST_POSTGRES") else { return };
    core_suite(&url).await;
    relational_suite(&url).await;
    relations_suite(&url).await;
}

#[tokio::test]
async fn scylla() {
    let Ok(url) = std::env::var("LUNA_TEST_SCYLLA") else { return };
    core_suite(&url).await;
    relations_suite(&url).await;
}

#[tokio::test]
async fn scylla_refuses_what_it_cannot_enforce() {
    let s = schema(&[warn_model("x")]);
    let err = Database::connect("scylla://127.0.0.1:1/ks", s).await.unwrap_err();
    assert!(matches!(err, DbError::Schema(_)), "{err:?}");
}

#[tokio::test]
async fn json_transactions_conflict_instead_of_losing_writes() {
    let db = Database::connect("memory://", schema(&[warn_model("c")])).await.unwrap();
    let create = |case: i64| {
        serde_json::to_vec(&json!({"model": "Warn", "op": "create", "data": {"guild_id": 1, "case": case}})).unwrap()
    };
    let tx = db.begin().await.unwrap();
    tx.run(&create(1)).await.unwrap();
    db.run(&create(2)).await.unwrap();
    assert!(matches!(tx.commit().await, Err(DbError::Conflict(_))));
    let count = db.run(br#"{"model": "Warn", "op": "count"}"#).await.unwrap();
    assert_eq!(count, b"1");
}
