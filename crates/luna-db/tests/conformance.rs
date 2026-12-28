//! The same requests against every backend must give the same answers.

use std::sync::atomic::{AtomicU32, Ordering};

use luna_db::{Database, DbError, Schema};
use serde_json::{Value, json};

static RUN: AtomicU32 = AtomicU32::new(0);

/// Unique per run, so a shared server is fine.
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
    let response = db.run(&serde_json::to_vec(&request).unwrap()).await?;
    Ok(serde_json::from_slice(&response).unwrap())
}

async fn ok(db: &Database, request: Value) -> Value {
    run(db, request.clone()).await.unwrap_or_else(|error| panic!("{request}: {error}"))
}

fn member(guild: i64, user: i64, name: &str, xp: i64) -> Value {
    json!({
        "guild_id": guild, "user_id": user, "name": name, "xp": xp, "ratio": 0.5,
        "tags": {"roles": [1, 2]}, "joined": format!("2026-01-0{user}T00:00:00Z"),
        "note": null, "avatar": null, "uid": null,
    })
}

fn users(rows: &Value) -> Vec<i64> {
    rows.as_array().unwrap().iter().map(|row| row["user_id"].as_i64().unwrap()).collect()
}

/// Everything a Scylla-compatible model supports.
#[expect(clippy::too_many_lines, reason = "one linear script per backend reads better than split helpers")]
async fn core_suite(url: &str) {
    let prefix = prefix();
    let db = Database::connect(url, schema(&[member_model(&prefix, false)])).await.unwrap();
    let pushed = db.push().await.unwrap();
    if !matches!(db.backend(), "memory" | "json") {
        assert!(pushed.iter().any(|change| change.contains("created table")), "{pushed:?}");
        assert!(db.push().await.unwrap().is_empty(), "push is idempotent");
    }
    let with = |op: &str, args: Value| request("Member", op, args);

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
    assert_eq!(ok(&db, with("count", json!({}))).await, 4);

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
    assert_eq!(
        after.as_array().unwrap().iter().map(|row| row["xp"].as_i64().unwrap()).collect::<Vec<_>>(),
        [30, 14, 19]
    );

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
    assert_eq!(ok(&db, with("count", json!({}))).await, 2);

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
    for (guild, user, name, xp) in [(1, 1, "ann", 30), (1, 2, "ben", 10), (1, 3, "cat", 20), (2, 1, "ann", 5)] {
        ok(&db, create("Member", json!({"guild_id": guild, "user_id": user, "name": name, "xp": xp}))).await;
    }
    for (guild, user, number, reason) in [(1, 1, 1, "spam"), (1, 1, 2, "caps"), (2, 1, 1, "spam")] {
        ok(&db, create("Warn", json!({"guild_id": guild, "user_id": user, "n": number, "reason": reason}))).await;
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
        servers[0]["members"].as_array().unwrap().iter().map(|member| member["name"].as_str().unwrap()).collect();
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
    assert!(matches!(err, DbError::Schema(ref message) if message.contains("Settings")), "{err:?}");
}

/// Auto ids, secondary unique keys and transactions.
async fn relational_suite(url: &str) {
    let prefix = prefix();
    let db = Database::connect(url, schema(&[warn_model(&prefix)])).await.unwrap();
    db.push().await.unwrap();
    let warn = |op: &str, args: Value| request("Warn", op, args);
    let ids: Vec<i64> = create_three(&db, &warn).await;
    assert_eq!(ids, [1, 2, 3]);

    let dup = run(&db, warn("create", json!({"data": {"id": 0, "guild_id": 1, "case": 1, "reason": null}}))).await;
    assert!(
        matches!(dup, Err(DbError::UniqueViolation { ref fields, .. }) if fields == &["guild_id", "case"]),
        "{dup:?}"
    );

    ok(&db, warn("delete", json!({"where": {"id": 3}}))).await;
    let next = ok(&db, warn("create", json!({"data": {"guild_id": 1, "case": 9}}))).await;
    // Postgres sequences can skip a value after a failed insert, so only check for reuse.
    assert!(next["id"].as_i64().unwrap() > 3, "ids of deleted rows are not reused");

    let explicit = ok(&db, warn("create", json!({"data": {"id": 50, "guild_id": 2, "case": 1}}))).await;
    assert_eq!(explicit["id"], 50);

    let after_explicit = ok(&db, warn("create", json!({"data": {"guild_id": 2, "case": 2}}))).await;
    assert_eq!(after_explicit["id"], 51);

    let by_case = ok(&db, warn("find_unique", json!({"where": {"guild_id": 1, "case": 2}}))).await;
    assert_eq!(by_case["id"], 2);

    let up = ok(&db, warn("upsert", json!({"where": {"guild_id": 1, "case": 2}, "create": {"guild_id": 1, "case": 2}, "update": {"reason": "edited"}}))).await;
    assert_eq!((up["id"].as_i64(), up["reason"].as_str()), (Some(2), Some("edited")));

    let collide = run(&db, warn("update", json!({"where": {"id": 2}, "data": {"case": 1}}))).await;
    assert!(matches!(collide, Err(DbError::UniqueViolation { .. })), "{collide:?}");

    let tx = db.begin().await.unwrap();
    tx.run(&serde_json::to_vec(&warn("create", json!({"data": {"guild_id": 7, "case": 1}}))).unwrap()).await.unwrap();
    tx.rollback().await.unwrap();
    assert!(matches!(tx.commit().await, Err(DbError::TransactionClosed)));
    assert_eq!(ok(&db, warn("count", json!({"where": {"guild_id": 7}}))).await, 0);

    let tx = db.begin().await.unwrap();
    tx.run(&serde_json::to_vec(&warn("create", json!({"data": {"guild_id": 7, "case": 1}}))).unwrap()).await.unwrap();
    tx.run(
        &serde_json::to_vec(&warn("update_many", json!({"where": {"guild_id": 1}, "data": {"reason": "tx"}}))).unwrap(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(ok(&db, warn("count", json!({"where": {"reason": "tx"}}))).await, 3);
    assert_eq!(ok(&db, warn("count", json!({"where": {"guild_id": 7}}))).await, 1);
    db.close().await;
}

async fn create_three(db: &Database, warn: &impl Fn(&str, Value) -> Value) -> Vec<i64> {
    let mut ids = Vec::new();
    for case in 1..=3 {
        let row = ok(db, warn("create", json!({"data": {"id": 0, "guild_id": 1, "case": case, "reason": null}}))).await;
        ids.push(row["id"].as_i64().unwrap());
    }
    ids
}

fn edge_model(prefix: &str) -> Value {
    let field = |name: &str, kind: &str| json!({"name": name, "column": name, "kind": kind, "nullable": name != "id" && name != "name"});
    json!({
        "name": "Edge", "table": format!("{prefix}_edges"), "primary_key": ["id"],
        "fields": [field("id", "int"), field("name", "text"), field("note", "text"), field("n", "int"), field("x", "float"),
                   field("at", "timestamp"), field("data", "json"), field("blob", "bytes"), field("flag", "bool")],
    })
}

fn edge(op: &str, args: Value) -> Value {
    request("Edge", op, args)
}

fn ids(rows: &Value) -> Vec<i64> {
    rows.as_array().unwrap().iter().map(|row| row["id"].as_i64().unwrap()).collect()
}

async fn reset(db: &Database) {
    ok(db, edge("delete_many", json!({}))).await;
}

async fn create_edge(db: &Database, data: Value) -> Value {
    ok(db, edge("create", json!({ "data": data }))).await
}

async fn get_edge(db: &Database, id: i64) -> Value {
    ok(db, edge("find_unique", json!({"where": {"id": id}}))).await
}

async fn update_edge(db: &Database, id: i64, data: Value) -> Result<Value, DbError> {
    run(db, edge("update", json!({"where": {"id": id}, "data": data}))).await
}

/// Runs each filter with `find_many` and `count` and compares the ids, in primary key order.
async fn expect_ids(db: &Database, cases: Vec<(Value, Vec<i64>)>) {
    for (filter, expected) in cases {
        let rows = ok(db, edge("find_many", json!({"where": filter}))).await;
        assert_eq!(ids(&rows), expected, "{} {filter}", db.backend());
        let count = ok(db, edge("count", json!({"where": filter}))).await;
        assert_eq!(count, expected.len(), "count {} {filter}", db.backend());
    }
}

fn is_query_error(result: &Result<Value, DbError>) -> bool {
    matches!(result, Err(DbError::Query(_)))
}

async fn edge_suite(url: &str) {
    let db = Database::connect(url, schema(&[edge_model(&prefix())])).await.unwrap();
    db.push().await.unwrap();
    nulls(&db).await;
    text(&db).await;
    integers(&db).await;
    floats(&db).await;
    timestamps(&db).await;
    bytes_and_bools(&db).await;
    query_corners(&db).await;
    db.close().await;
}

/// A field left out, an explicit null and an empty value are three different things.
async fn nulls(db: &Database) {
    reset(db).await;
    let created = create_edge(db, json!({"id": 1, "name": "a"})).await;
    for col in ["note", "n", "x", "at", "data", "blob", "flag"] {
        assert_eq!(created[col], Value::Null, "{col}");
    }
    assert_eq!(get_edge(db, 1).await, created, "a left-out optional field reads back as null");
    assert!(
        is_query_error(&run(db, edge("create", json!({"data": {"id": 2}}))).await),
        "a required field without a default"
    );
    assert!(is_query_error(&run(db, edge("create", json!({"data": {"id": 2, "name": null}}))).await));

    let empty = json!({"id": 2, "name": "", "note": "", "n": 0, "x": 0.0, "blob": "", "flag": false, "data": {}});
    let mut expected = empty.clone();
    expected["at"] = Value::Null;
    assert_eq!(create_edge(db, empty).await, expected, "empty values are not null");
    assert_eq!(get_edge(db, 2).await, expected);
    create_edge(db, json!({"id": 3, "name": "c", "note": "x", "n": 5, "data": [null], "flag": true})).await;

    expect_ids(
        db,
        vec![
            (json!({"note": null}), vec![1]),
            (json!({"note": {"equals": null}}), vec![1]),
            (json!({"note": {"not": null}}), vec![2, 3]),
            (json!({"note": ""}), vec![2]),
            (json!({"note": {"not": "x"}}), vec![2]),
            (json!({"n": {"not_in": [5]}}), vec![2]),
            (json!({"n": {"not_in": []}}), vec![2, 3]),
            (json!({"n": {"in": []}}), vec![]),
            (json!({"n": {"not": {"gt": 1}}}), vec![2]),
            (json!({"NOT": {"n": 5}}), vec![2]),
            (json!({"NOT": [{"n": 5}, {"note": "x"}]}), vec![2]),
            (json!({"OR": [{"n": 5}, {"note": null}]}), vec![1, 3]),
            (json!({"OR": []}), vec![]),
            (json!({"NOT": {"OR": []}}), vec![1, 2, 3]),
            (json!({"AND": []}), vec![1, 2, 3]),
            (json!({"data": null}), vec![1]),
            (json!({"data": {"not": null}}), vec![2, 3]),
            (json!({"blob": null}), vec![1, 3]),
            (json!({"flag": false}), vec![2]),
            (json!({"flag": {"not": true}}), vec![2]),
        ],
    )
    .await;
    assert!(is_query_error(&run(db, edge("find_many", json!({"where": {"n": {"in": [null]}}}))).await));
    assert!(is_query_error(&run(db, edge("find_many", json!({"where": {"n": {"gt": null}}}))).await));
    assert!(is_query_error(&run(db, edge("find_many", json!({"where": {"data": {"a": 1}}}))).await));

    let bumped = update_edge(db, 1, json!({"n": {"increment": 1}, "x": {"multiply": 2}})).await.unwrap();
    assert_eq!((&bumped["n"], &bumped["x"]), (&Value::Null, &Value::Null), "arithmetic on null stays null");

    let cleared = update_edge(db, 3, json!({"note": null, "data": null, "flag": null})).await.unwrap();
    assert_eq!((&cleared["note"], &cleared["data"], &cleared["flag"]), (&Value::Null, &Value::Null, &Value::Null));
    assert_eq!(get_edge(db, 3).await, cleared);
    expect_ids(db, vec![(json!({"note": null}), vec![1, 3])]).await;
}

const NAMES: [&str; 22] = [
    "Émile",
    "émile",
    "ÉMILE",
    "zoë",
    "Zoë",
    "ΟΔΟΣ",
    "οδο\u{3c2}",
    "日本語",
    "😀 emoji",
    "a\nb",
    "quote's \"x\"",
    "back\\slash",
    "100% _x_",
    "[glob]*?",
    "Ab",
    "aB",
    "b",
    "B",
    "ı",
    "I",
    "straße",
    "STRASSE",
];

fn ids_of(names: &[&str]) -> Vec<i64> {
    names
        .iter()
        .map(|name| i64::try_from(NAMES.iter().position(|stored| stored == name).unwrap()).unwrap() + 1)
        .collect()
}

/// Text is compared and sorted by code point and matched case-insensitively by Unicode simple
/// case folding everywhere, whatever the server's locale. Wildcards in patterns are literal.
async fn text(db: &Database) {
    reset(db).await;
    for (index, name) in NAMES.iter().enumerate() {
        create_edge(db, json!({"id": index + 1, "name": name})).await;
    }
    let stored = ok(db, edge("find_many", json!({}))).await;
    let names: Vec<&str> = stored.as_array().unwrap().iter().map(|row| row["name"].as_str().unwrap()).collect();
    assert_eq!(names, NAMES, "text round-trips exactly");

    let mut sorted = NAMES.to_vec();
    sorted.sort_unstable();
    let by_name = ok(db, edge("find_many", json!({"order_by": {"name": "asc"}}))).await;
    assert_eq!(ids(&by_name), ids_of(&sorted), "{}: code point order, not the locale's", db.backend());

    let below_a: Vec<&str> = NAMES.iter().copied().filter(|name| *name < "a").collect();
    let from_z: Vec<&str> = NAMES.iter().copied().filter(|name| *name >= "Z").collect();

    let insensitive = |op: &str, value: &str| json!({"name": {op: value, "mode": "insensitive"}});
    expect_ids(
        db,
        vec![
            (json!({"name": {"lt": "a"}}), ids_of(&below_a)),
            (json!({"name": {"gte": "Z"}}), ids_of(&from_z)),
            (json!({"name": {"starts_with": "É"}}), ids_of(&["Émile", "ÉMILE"])),
            (json!({"name": {"contains": "ë"}}), ids_of(&["zoë", "Zoë"])),
            (insensitive("equals", "émile"), ids_of(&["Émile", "émile", "ÉMILE"])),
            (insensitive("equals", "ZOË"), ids_of(&["zoë", "Zoë"])),
            (insensitive("ends_with", "ος"), ids_of(&["ΟΔΟΣ", "οδο\u{3c2}"])),
            (insensitive("starts_with", "ab"), ids_of(&["Ab", "aB"])),
            (insensitive("equals", "i"), ids_of(&["I"])),
            (insensitive("equals", "ı"), ids_of(&["ı"])),
            (insensitive("equals", "strasse"), ids_of(&["STRASSE"])),
            (insensitive("equals", "日本語"), ids_of(&["日本語"])),
            (insensitive("contains", "😀"), ids_of(&["😀 emoji"])),
            (json!({"name": {"contains": "%"}}), ids_of(&["100% _x_"])),
            (json!({"name": {"contains": "_"}}), ids_of(&["100% _x_"])),
            (json!({"name": {"contains": "\\"}}), ids_of(&["back\\slash"])),
            (json!({"name": {"contains": "*"}}), ids_of(&["[glob]*?"])),
            (json!({"name": {"starts_with": "["}}), ids_of(&["[glob]*?"])),
            (json!({"name": {"ends_with": "?"}}), ids_of(&["[glob]*?"])),
            (json!({"name": {"contains": "'s \""}}), ids_of(&["quote's \"x\""])),
            (json!({"name": {"contains": "\n"}}), ids_of(&["a\nb"])),
            (insensitive("contains", "% _X_"), ids_of(&["100% _x_"])),
            (insensitive("contains", "[GLOB]*?"), ids_of(&["[glob]*?"])),
            (insensitive("ends_with", "\\SLASH"), ids_of(&["back\\slash"])),
            (insensitive("contains", "."), vec![]),
            (insensitive("contains", ""), (1..=22).collect()),
        ],
    )
    .await;

    assert!(
        is_query_error(&run(db, edge("create", json!({"data": {"id": 99, "name": "a\u{0}b"}}))).await),
        "NUL is refused"
    );
    assert!(is_query_error(
        &run(db, edge("create", json!({"data": {"id": 99, "name": "a", "data": {"k": "\u{0}"}}}))).await
    ));
    assert!(is_query_error(&run(db, edge("find_many", json!({"where": {"name": {"contains": "\u{0}"}}}))).await));

    // A megabyte of mixed-width text, and a large JSON document.
    let big = "ab😀ü".repeat(100_000);
    let doc: Vec<Value> = (0..5_000).map(|index| json!({"i": index, "s": "x".repeat(20)})).collect();
    create_edge(db, json!({"id": 100, "name": big, "data": doc})).await;
    let row = get_edge(db, 100).await;
    assert_eq!(row["name"], big.as_str());
    assert_eq!(row["data"], Value::Array(doc));
    expect_ids(db, vec![(insensitive("contains", "😀ÜAB😀"), vec![100])]).await;
}

/// Every i64 round-trips exactly, including snowflakes past 2**53; anything outside fails the
/// same way everywhere instead of wrapping, saturating or turning into a float.
async fn integers(db: &Database) {
    reset(db).await;
    let snowflake = 1_234_567_890_123_456_789_i64;
    let values = [i64::MIN, -1, 0, 1, (1 << 53) + 1, snowflake, i64::MAX];
    for (index, number) in values.iter().enumerate() {
        create_edge(db, json!({"id": index + 1, "name": "n", "n": number})).await;
    }
    let rows = ok(db, edge("find_many", json!({"order_by": {"n": "desc"}}))).await;
    let read: Vec<i64> = rows.as_array().unwrap().iter().map(|row| row["n"].as_i64().unwrap()).collect();
    assert_eq!(read, values.iter().rev().copied().collect::<Vec<_>>());
    expect_ids(
        db,
        vec![
            (json!({"n": (1_i64 << 53) + 1}), vec![5]),
            (json!({"n": 1_i64 << 53}), vec![]),
            (json!({"n": {"gt": 1_i64 << 53}}), vec![5, 6, 7]),
            (json!({"n": {"in": [i64::MIN, i64::MAX]}}), vec![1, 7]),
            (json!({"id": i64::MAX}), vec![]),
        ],
    )
    .await;

    for too_big in [json!(u64::MAX), json!(9_223_372_036_854_775_808_u64), json!(1e20), json!(1.5)] {
        assert!(
            is_query_error(&run(db, edge("create", json!({"data": {"id": 50, "name": "x", "n": too_big}}))).await),
            "{too_big}"
        );
        assert!(is_query_error(&run(db, edge("find_many", json!({"where": {"n": too_big}}))).await), "{too_big}");
    }

    for (id, change) in [
        (7, json!({"n": {"increment": 1}})),
        (1, json!({"n": {"decrement": 1}})),
        (6, json!({"n": {"multiply": 10}})),
        (1, json!({"n": {"divide": -1}})),
        (1, json!({"n": {"multiply": -1}})),
    ] {
        let before = get_edge(db, id).await;
        assert!(is_query_error(&update_edge(db, id, change.clone()).await), "{}: {change} must overflow", db.backend());
        assert_eq!(get_edge(db, id).await, before, "a failed update changes nothing");
    }
    // Scylla updates matching records one by one, so only the others promise all or nothing.
    let all =
        run(db, edge("update_many", json!({"where": {"n": {"gte": 0}}, "data": {"n": {"increment": i64::MAX}}}))).await;
    assert!(is_query_error(&all), "{all:?}");
    if db.backend() != "scylla" {
        assert_eq!(get_edge(db, 3).await["n"], 0, "update_many is all or nothing");
    }

    create_edge(db, json!({"id": 20, "name": "div", "n": -7})).await;
    assert_eq!(
        update_edge(db, 20, json!({"n": {"divide": 2}})).await.unwrap()["n"],
        -3,
        "integer division truncates toward zero"
    );
    assert!(is_query_error(&update_edge(db, 20, json!({"n": {"divide": 0}})).await));

    let numbers =
        json!({"u": u64::MAX, "i": i64::MIN, "f": 0.1, "big": 1e300, "tiny": 5e-324, "nested": [[1, 2.5, -0.5]]});
    create_edge(db, json!({"id": 21, "name": "json", "data": numbers})).await;
    assert_eq!(get_edge(db, 21).await["data"], numbers, "numbers inside JSON round-trip");
}

async fn floats(db: &Database) {
    reset(db).await;
    let values = [-f64::MAX, -2.5, -0.0, 5e-324, 1e-300, 0.1, 1.0, f64::MAX];
    for (index, number) in values.iter().enumerate() {
        create_edge(db, json!({"id": index + 1, "name": "x", "x": number})).await;
    }
    for (id, number) in (1..).zip(values) {
        let read = get_edge(db, id).await["x"].as_f64().unwrap();
        assert_eq!(
            read.to_bits(),
            (number + 0.0).to_bits(),
            "{}: {number} (a negative zero is stored as zero)",
            db.backend()
        );
    }
    let rows = ok(db, edge("find_many", json!({"order_by": {"x": "desc"}}))).await;
    assert_eq!(ids(&rows), [8, 7, 6, 5, 4, 3, 2, 1]);
    expect_ids(
        db,
        vec![(json!({"x": {"gt": 0}}), vec![4, 5, 6, 7, 8]), (json!({"x": 0}), vec![3]), (json!({"x": 1}), vec![7])],
    )
    .await;

    assert_eq!(
        update_edge(db, 6, json!({"x": {"increment": 0.2}})).await.unwrap()["x"],
        0.1 + 0.2,
        "IEEE doubles everywhere"
    );

    let zero = update_edge(db, 3, json!({"x": {"multiply": -1}})).await.unwrap()["x"].as_f64().unwrap();
    assert_eq!(zero.to_bits(), 0.0_f64.to_bits(), "{}: arithmetic never stores a negative zero", db.backend());
    assert_eq!(get_edge(db, 3).await["x"].as_f64().unwrap().to_bits(), 0.0_f64.to_bits());
    for (id, change) in [
        (8, json!({"x": {"multiply": 2}})),
        (1, json!({"x": {"decrement": f64::MAX}})),
        (8, json!({"x": {"divide": 1e-300}})),
    ] {
        let before = get_edge(db, id).await;
        assert!(is_query_error(&update_edge(db, id, change.clone()).await), "{}: {change} must overflow", db.backend());
        assert_eq!(get_edge(db, id).await, before);
    }
    assert!(is_query_error(&update_edge(db, 7, json!({"x": {"divide": 0.0}})).await));
}

/// Offsets are normalized to UTC and precision stops at microseconds (milliseconds on Scylla),
/// whatever the server's time zone.
async fn timestamps(db: &Database) {
    reset(db).await;
    let is_scylla = db.backend() == "scylla";
    let precise = |timestamp: &str| -> String {
        if !is_scylla {
            return timestamp.to_owned();
        }

        let (seconds, fraction) = timestamp.split_once('.').unwrap();
        format!("{seconds}.{}000Z", &fraction[..3])
    };
    let cases = [
        ("2026-03-01T12:00:00+05:45", "2026-03-01T06:15:00.000000Z"),
        ("2026-03-01T12:00:00", "2026-03-01T12:00:00.000000Z"),
        ("2026-03-01T12:00:00.123456Z", "2026-03-01T12:00:00.123456Z"),
        ("2026-03-01T12:00:00.123456789Z", "2026-03-01T12:00:00.123456Z"),
        ("1969-12-31T23:59:59.999999Z", "1969-12-31T23:59:59.999999Z"),
        ("0001-01-01T00:00:00Z", "0001-01-01T00:00:00.000000Z"),
        ("9999-12-31T23:59:59.999999Z", "9999-12-31T23:59:59.999999Z"),
        ("2026-03-29T01:30:00-01:00", "2026-03-29T02:30:00.000000Z"),
    ];
    for (id, (input, expected)) in (1..).zip(cases) {
        let created = create_edge(db, json!({"id": id, "name": "t", "at": input})).await;
        assert_eq!(created["at"], precise(expected), "{}: create returns what is stored", db.backend());
        assert_eq!(get_edge(db, id).await["at"], precise(expected), "{}: {input}", db.backend());
    }
    let mut chronological: Vec<(String, i64)> =
        (1..).zip(cases).map(|(id, (_, expected))| (precise(expected), id)).collect();
    chronological.sort();
    let rows = ok(db, edge("find_many", json!({"order_by": [{"at": "asc"}, {"id": "asc"}]}))).await;
    assert_eq!(ids(&rows), chronological.iter().map(|(_, id)| *id).collect::<Vec<_>>());
    expect_ids(
        db,
        vec![
            (json!({"at": "2026-03-01T12:00:00.123456Z"}), vec![3, 4]),
            (json!({"at": "2026-03-01T12:00:00.123456999Z"}), vec![3, 4]),
            (json!({"at": "2026-03-01T17:45:00+05:45"}), vec![2]),
            (json!({"at": {"gt": "2026-03-01T12:00:00+05:45"}}), vec![2, 3, 4, 7, 8]),
            (json!({"at": {"lt": "1970-01-01T00:00:00Z"}}), vec![5, 6]),
            (json!({"at": {"in": ["2026-03-01T06:15:00Z", "2026-03-29T02:30:00Z"]}}), vec![1, 8]),
        ],
    )
    .await;
    let moved = update_edge(db, 1, json!({"at": "2026-03-01T00:00:00.000001-12:00"})).await.unwrap();
    assert_eq!(moved["at"], precise("2026-03-01T12:00:00.000001Z"));
    for bad in ["2026-13-01T00:00:00Z", "yesterday", "2026-03-01", "+10000-01-01T00:00:00Z"] {
        assert!(
            is_query_error(&run(db, edge("create", json!({"data": {"id": 50, "name": "t", "at": bad}}))).await),
            "{bad}"
        );
    }
}

async fn bytes_and_bools(db: &Database) {
    reset(db).await;
    for (id, blob, flag) in [
        (1, "/w==", json!(true)),
        (2, "AP8=", json!(false)),
        (3, "", json!(null)),
        (4, "AAA=", json!(true)),
        (5, "AA==", json!(false)),
    ] {
        create_edge(db, json!({"id": id, "name": "b", "blob": blob, "flag": flag})).await;
    }
    // Bytes sort by value, unsigned.
    let by_blob = ok(db, edge("find_many", json!({"order_by": {"blob": "asc"}}))).await;
    assert_eq!(ids(&by_blob), [3, 5, 4, 2, 1]);

    let by_flag = ok(db, edge("find_many", json!({"order_by": [{"flag": "desc"}, {"id": "desc"}]}))).await;
    assert_eq!(ids(&by_flag), [3, 4, 1, 5, 2], "nulls first when descending");

    let by_flag = ok(db, edge("find_many", json!({"order_by": {"flag": "asc"}}))).await;
    assert_eq!(ids(&by_flag), [2, 5, 1, 4, 3], "nulls last when ascending");
    expect_ids(
        db,
        vec![
            (json!({"blob": "AA=="}), vec![5]),
            (json!({"blob": {"in": ["", "/w=="]}}), vec![1, 3]),
            (json!({"flag": {"gt": false}}), vec![1, 4]),
        ],
    )
    .await;
    assert!(is_query_error(
        &run(db, edge("create", json!({"data": {"id": 9, "name": "b", "blob": "not base64!"}}))).await
    ));
}

async fn query_corners(db: &Database) {
    reset(db).await;
    for id in 1..=10 {
        let n = if id == 10 { Value::Null } else { json!(id % 3) };
        create_edge(db, json!({"id": id, "name": format!("r{id}"), "n": n})).await;
    }
    let find = |args: Value| edge("find_many", args);
    assert_eq!(ok(db, find(json!({"take": 0}))).await, json!([]));
    assert_eq!(ok(db, find(json!({"skip": 100}))).await, json!([]));
    assert_eq!(ok(db, find(json!({"skip": u64::MAX, "take": 1}))).await, json!([]));
    assert_eq!(ids(&ok(db, find(json!({"take": u64::MAX}))).await).len(), 10);

    let ordered = ok(db, find(json!({"order_by": [{"n": "desc"}, {"id": "desc"}]}))).await;
    assert_eq!(ids(&ordered), [10, 8, 5, 2, 7, 4, 1, 9, 6, 3]);

    let first_wins = ok(db, find(json!({"order_by": [{"n": "asc"}, {"n": "desc"}], "skip": 2, "take": 3}))).await;
    assert_eq!(ids(&first_wins), [9, 1, 4]);

    let first = ok(db, edge("find_first", json!({"order_by": {"n": "asc"}, "skip": 3}))).await;
    assert_eq!(first["id"], 1);

    let many: Vec<i64> = (-200..200).collect();
    expect_ids(
        db,
        vec![
            (json!({"id": {"in": many}}), (1..=10).collect()),
            (json!({"id": {"in": [2, 2, 3, 2]}}), vec![2, 3]),
            (json!({"id": {"not_in": many}}), vec![]),
            (json!({"n": {"lte": 1, "gte": 1}}), vec![1, 4, 7]),
            (json!({"n": {"not": {"in": [0, 1]}}}), vec![2, 5, 8]),
            (json!({"OR": [{"n": 0}, {"AND": [{"id": {"gt": 8}}, {"NOT": {"n": 0}}]}]}), vec![3, 6, 9]),
            (json!({"id": {"gt": 3}, "AND": {"id": {"lt": 6}}}), vec![4, 5]),
            (json!({"name": {"in": ["r1", "R1", "r10"]}}), vec![1, 10]),
        ],
    )
    .await;

    assert_eq!(
        ok(db, edge("update_many", json!({"where": {"n": 0}, "data": {}}))).await,
        3,
        "no changes counts the matches"
    );
    assert_eq!(ok(db, edge("delete_many", json!({"where": {"id": 99}}))).await, 0);
    assert_eq!(update_edge(db, 1, json!({"n": {"set": 42}})).await.unwrap()["n"], 42);
    assert_eq!(
        ok(db, edge("find_unique", json!({"where": {"id": 1, "n": 41}}))).await,
        Value::Null,
        "extra conditions still apply"
    );

    let mismatch = run(db, edge("update", json!({"where": {"id": 1, "n": 41}, "data": {"note": "x"}}))).await;
    assert!(matches!(mismatch, Err(DbError::NotFound { .. })), "{mismatch:?}");
    assert_eq!(ok(db, edge("delete", json!({"where": {"id": 2}}))).await["name"], "r2");
    for bad in [
        edge("find_many", json!({"where": {"nope": 1}})),
        edge("find_many", json!({"where": {"n": {"like": 1}}})),
        edge("find_many", json!({"where": {"n": {"contains": "1"}}})),
        edge("find_many", json!({"where": {"name": {"equals": "a", "mode": "loud"}}})),
        edge("find_many", json!({"order_by": {"data": "asc"}})),
        edge("find_many", json!({"order_by": {"n": "up"}})),
        edge("update", json!({"where": {"id": 1}, "data": {"nope": 1}})),
        edge("update", json!({"where": {"id": 1}, "data": {"n": {"increment": 1, "decrement": 1}}})),
        edge("update", json!({"where": {"id": 1}, "data": {"name": {"increment": 1}}})),
        edge("create", json!({"data": {"id": 11, "name": "x", "nope": 1}})),
    ] {
        assert!(is_query_error(&run(db, bad.clone()).await), "{bad}");
    }
}

fn counter_model(prefix: &str) -> Value {
    json!({
        "name": "Counter", "table": format!("{prefix}_counters"), "primary_key": ["k"],
        "fields": [{"name": "k", "column": "k", "kind": "text"}, {"name": "hits", "column": "hits", "kind": "int", "default": 0}],
    })
}

fn request(model: &str, op: &str, args: Value) -> Value {
    let Value::Object(args) = args else { panic!("request arguments are a mapping, got {args}") };
    let mut request = json!({"model": model, "op": op});
    request.as_object_mut().unwrap().extend(args);
    request
}

async fn race(db: &Database, writers: usize, request: &Value) -> Vec<Result<Value, DbError>> {
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..writers {
        let (db, request) = (db.clone(), request.clone());
        tasks.spawn(async move { run(&db, request).await });
    }
    tasks.join_all().await
}

/// Writers racing on one record: atomic increments lose nothing and exactly one create wins.
async fn concurrency_suite(url: &str) {
    const WRITERS: usize = 12;
    let db = Database::connect(url, schema(&[counter_model(&prefix())])).await.unwrap();
    db.push().await.unwrap();
    let counter = |op: &str, args: Value| request("Counter", op, args);

    let upsert = counter(
        "upsert",
        json!({"where": {"k": "a"}, "create": {"k": "a", "hits": 1}, "update": {"hits": {"increment": 1}}}),
    );
    for result in race(&db, WRITERS, &upsert).await {
        result.unwrap_or_else(|error| panic!("{}: {error}", db.backend()));
    }
    let upserted = ok(&db, counter("find_unique", json!({"where": {"k": "a"}}))).await;
    assert_eq!(upserted["hits"], WRITERS, "{}: concurrent upserts", db.backend());

    let results = race(&db, WRITERS, &counter("create", json!({"data": {"k": "b"}}))).await;
    assert_eq!(
        results.iter().filter(|result| result.is_ok()).count(),
        1,
        "{}: one create wins: {results:?}",
        db.backend()
    );
    assert!(results.iter().all(|result| matches!(result, Ok(_) | Err(DbError::UniqueViolation { .. }))), "{results:?}");

    let update = counter("update", json!({"where": {"k": "b"}, "data": {"hits": {"increment": 2}}}));
    for result in race(&db, WRITERS, &update).await {
        result.unwrap_or_else(|error| panic!("{}: {error}", db.backend()));
    }
    let update_many = counter("update_many", json!({"where": {"k": "b"}, "data": {"hits": {"decrement": 1}}}));
    for result in race(&db, WRITERS, &update_many).await {
        result.unwrap_or_else(|error| panic!("{}: {error}", db.backend()));
    }
    let updated = ok(&db, counter("find_unique", json!({"where": {"k": "b"}}))).await;
    assert_eq!(updated["hits"], WRITERS, "{}: concurrent updates", db.backend());
    db.close().await;
}

/// Every request inside a transaction is atomic, and a failed one leaves the transaction usable.
async fn transaction_suite(url: &str) {
    let db = Database::connect(url, schema(&[warn_model(&prefix())])).await.unwrap();
    db.push().await.unwrap();
    let warn = |op: &str, args: Value| serde_json::to_vec(&request("Warn", op, args)).unwrap();
    let cases = |rows: &[u8]| -> Vec<i64> {
        let rows: Value = serde_json::from_slice(rows).unwrap();
        rows.as_array().unwrap().iter().map(|row| row["case"].as_i64().unwrap()).collect()
    };
    let all = warn("find_many", json!({"order_by": {"case": "asc"}}));

    let tx = db.begin().await.unwrap();
    tx.run(&warn("create", json!({"data": {"guild_id": 1, "case": 1}}))).await.unwrap();
    let dup = tx.run(&warn("create", json!({"data": {"guild_id": 1, "case": 1}}))).await;
    assert!(matches!(dup, Err(DbError::UniqueViolation { .. })), "{dup:?}");

    let partial =
        tx.run(&warn("create_many", json!({"data": [{"guild_id": 1, "case": 2}, {"guild_id": 1, "case": 1}]}))).await;
    assert!(matches!(partial, Err(DbError::UniqueViolation { .. })), "{partial:?}");
    tx.run(&warn("create", json!({"data": {"guild_id": i64::MAX, "case": 3}}))).await.unwrap();
    let overflow = tx.run(&warn("update_many", json!({"data": {"guild_id": {"increment": 1}}}))).await;
    assert!(matches!(overflow, Err(DbError::Query(_))), "{overflow:?}");
    tx.run(&warn("create", json!({"data": {"guild_id": 1, "case": 4}}))).await.unwrap();
    assert_eq!(
        cases(&tx.run(&all).await.unwrap()),
        [1, 3, 4],
        "{}: the transaction reads its own writes, not the failed ones",
        db.backend()
    );
    assert_eq!(cases(&db.run(&all).await.unwrap()), Vec::<i64>::new(), "others do not see uncommitted writes");
    tx.commit().await.unwrap();
    assert_eq!(
        cases(&db.run(&all).await.unwrap()),
        [1, 3, 4],
        "{}: the failures did not abort the transaction",
        db.backend()
    );
    assert!(matches!(tx.run(&warn("count", json!({}))).await, Err(DbError::TransactionClosed)));
    assert!(matches!(tx.rollback().await, Err(DbError::TransactionClosed)));

    let tx = db.begin().await.unwrap();
    tx.run(&warn("update_many", json!({"data": {"reason": "gone"}}))).await.unwrap();
    tx.run(&warn("delete_many", json!({"where": {"case": {"gt": 1}}}))).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(cases(&db.run(&all).await.unwrap()), [1, 3, 4]);
    assert_eq!(
        db.run(&warn("count", json!({"where": {"reason": "gone"}}))).await.unwrap(),
        b"0",
        "a rolled back update is undone"
    );

    let tx = db.begin().await.unwrap();
    tx.run(&warn("create", json!({"data": {"guild_id": 9, "case": 9}}))).await.unwrap();
    drop(tx);
    assert_eq!(cases(&db.run(&all).await.unwrap()), [1, 3, 4], "dropping a transaction rolls it back");
    db.run(&warn("create", json!({"data": {"guild_id": 9, "case": 9}}))).await.unwrap();
    db.close().await;
}

fn profile_model(prefix: &str, version: u8) -> Value {
    let field = |name: &str, kind: &str| json!({"name": name, "column": name, "kind": kind});
    let with_default = |name: &str, kind: &str, default: Value| json!({"name": name, "column": name, "kind": kind, "default": default});
    let mut fields = vec![field("id", "int"), field("name", "text")];
    let mut indexes = vec![];
    let mut unique = vec![];
    if version >= 2 {
        fields.extend([
            json!({"name": "nick", "column": "nick", "kind": "text", "nullable": true}),
            with_default("level", "int", json!(1)),
            with_default("score", "float", json!(0.5)),
            with_default("verified", "bool", json!(false)),
            with_default("since", "timestamp", json!("2026-01-01T00:00:00+02:00")),
            with_default("prefs", "json", json!({"lang": "en", "quote": "it's"})),
            with_default("avatar", "bytes", json!("AQI=")),
            with_default("motto", "text", json!("it's \"fine\"")),
        ]);
        indexes.push(json!(["level"]));
    }
    match version {
        3 => fields.push(field("required", "text")),
        4 => unique.push(json!(["name"])),
        _ => {}
    }
    json!({
        "name": "Profile", "table": format!("{prefix}_profiles"), "primary_key": ["id"],
        "fields": fields, "indexes": indexes, "unique": unique,
    })
}

/// `push()` on a table that already holds rows: new columns are filled with their defaults on
/// every backend, and changes existing rows cannot satisfy are refused.
async fn migration_suite(url: &str) {
    let prefix = prefix();
    let profile = |op: &str, args: Value| request("Profile", op, args);
    let db = Database::connect(url, schema(&[profile_model(&prefix, 1)])).await.unwrap();
    db.push().await.unwrap();
    for id in [1, 2] {
        ok(&db, profile("create", json!({"data": {"id": id, "name": "same"}}))).await;
    }
    db.close().await;

    let db = Database::connect(url, schema(&[profile_model(&prefix, 2)])).await.unwrap();
    let pushed = db.push().await.unwrap();
    if db.backend() != "json" {
        assert_eq!(pushed.iter().filter(|change| change.starts_with("added column")).count(), 8, "{pushed:?}");
        assert!(pushed.iter().any(|change| change.starts_with("created index")), "{pushed:?}");
        assert_eq!(db.push().await.unwrap(), Vec::<String>::new(), "push is idempotent");
    }
    let old = ok(&db, profile("find_unique", json!({"where": {"id": 1}}))).await;
    let expected = json!({
        "id": 1, "name": "same", "nick": null, "level": 1, "score": 0.5, "verified": false,
        "since": "2025-12-31T22:00:00.000000Z", "prefs": {"lang": "en", "quote": "it's"}, "avatar": "AQI=",
        "motto": "it's \"fine\"",
    });
    assert_eq!(old, expected, "{}: old rows read with the new defaults", db.backend());
    ok(&db, profile("create", json!({"data": {"id": 3, "name": "new", "level": 5}}))).await;
    assert_eq!(
        ids(&ok(&db, profile("find_many", json!({"where": {"level": 1}}))).await),
        [1, 2],
        "{}: old rows match their default",
        db.backend()
    );
    assert_eq!(ok(&db, profile("count", json!({"where": {"level": 1}}))).await, 2, "{}", db.backend());
    assert_eq!(ids(&ok(&db, profile("find_many", json!({"where": {"level": 5}}))).await), [3]);
    assert_eq!(ids(&ok(&db, profile("find_many", json!({"where": {"level": {"in": [1, 5]}}}))).await), [1, 2, 3]);
    assert_eq!(
        ids(&ok(&db, profile("find_many", json!({"where": {"verified": false, "nick": null}}))).await),
        [1, 2, 3]
    );

    let bumped = ok(&db, profile("update", json!({"where": {"id": 2}, "data": {"level": {"increment": 1}}}))).await;
    assert_eq!(bumped["level"], 2, "{}: arithmetic starts from the default", db.backend());
    db.close().await;

    for version in [3, 4] {
        let result = match Database::connect(url, schema(&[profile_model(&prefix, version)])).await {
            Ok(db) => db.push().await.map(drop),
            Err(error) => Err(error),
        };
        assert!(matches!(result, Err(DbError::Schema(_))), "v{version} on {url}: {result:?}");
    }
}

fn temp_path(name: &str) -> String {
    let directory = std::env::temp_dir().join(format!("luna-db-{}", prefix()));
    std::fs::create_dir_all(&directory).unwrap();
    directory.join(name).to_string_lossy().replace('\\', "/")
}

/// The URL of a server backend, or `None` to skip it. In CI (`LUNA_REQUIRE_SERVERS=1`) a
/// missing URL fails instead, so a broken service never turns into a silently green run.
fn server_url(variable: &str) -> Option<String> {
    match std::env::var(variable) {
        Ok(url) if !url.is_empty() => Some(url),
        _ if std::env::var("LUNA_REQUIRE_SERVERS").is_ok_and(|setting| setting == "1") => {
            panic!("{variable} is required when LUNA_REQUIRE_SERVERS=1")
        }
        _ => {
            eprintln!("skipped: set {variable} to run this backend");
            None
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memory() {
    core_suite("memory://").await;
    relational_suite("memory://").await;
    relations_suite("memory://").await;
    edge_suite("memory://").await;
    concurrency_suite("memory://").await;
    transaction_suite("memory://").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn json_file() {
    let path = temp_path("db.json");
    core_suite(&format!("json://{path}")).await;
    relational_suite(&format!("json://{path}")).await;
    relations_suite(&format!("json://{path}")).await;
    let document: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(document["format"], "luna.database");
    assert_eq!(document["tables"].as_object().unwrap().len(), 6, "tables of other schemas are kept");

    let url = format!("json://{}", temp_path("edges.json"));
    edge_suite(&url).await;
    concurrency_suite(&url).await;
    transaction_suite(&url).await;
    migration_suite(&url).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_file() {
    let path = temp_path("db.sqlite");
    let url = format!("sqlite://{path}");
    core_suite(&url).await;
    relational_suite(&url).await;
    relations_suite(&url).await;
    edge_suite(&url).await;
    concurrency_suite(&url).await;
    transaction_suite(&url).await;
    migration_suite(&url).await;
}

#[tokio::test]
async fn sqlite_memory() {
    relational_suite("sqlite::memory:").await;
    edge_suite("sqlite::memory:").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn postgres() {
    let Some(url) = server_url("LUNA_TEST_POSTGRES") else { return };
    core_suite(&url).await;
    relational_suite(&url).await;
    relations_suite(&url).await;
    edge_suite(&url).await;
    concurrency_suite(&url).await;
    transaction_suite(&url).await;
    migration_suite(&url).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scylla() {
    let Some(url) = server_url("LUNA_TEST_SCYLLA") else { return };
    core_suite(&url).await;
    relations_suite(&url).await;
    edge_suite(&url).await;
    concurrency_suite(&url).await;
    migration_suite(&url).await;
}

#[tokio::test]
async fn scylla_refuses_what_it_cannot_enforce() {
    let schema = schema(&[warn_model("x")]);
    let err = Database::connect("scylla://127.0.0.1:1/ks", schema).await.unwrap_err();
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
