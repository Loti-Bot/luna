use std::fmt::Write as _;

use crate::casefold;
use crate::query::{Arith, Change, CmpOp, Direction, Filter, Find, TextOp};
use crate::schema::{Kind, Model};
use crate::store::Output;
use crate::value::{Row, Value, format_timestamp};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    Postgres,
    Sqlite,
}

/// Both servers accept more, but this keeps a multi-row insert well under either limit.
const MAX_PARAMS: usize = 30_000;

#[derive(Debug, Default)]
pub struct Stmt {
    pub sql: String,
    pub params: Vec<(Value, Kind)>,
}

struct Builder<'m> {
    dialect: Dialect,
    model: &'m Model,
    stmt: Stmt,
}

pub(super) fn quote(name: &str) -> String {
    format!("\"{name}\"")
}

impl<'m> Builder<'m> {
    fn new(dialect: Dialect, model: &'m Model) -> Self {
        Self { dialect, model, stmt: Stmt::default() }
    }

    fn push(&mut self, sql: &str) {
        self.stmt.sql.push_str(sql);
    }

    fn param(&mut self, value: Value, kind: Kind) {
        self.stmt.params.push((value, kind));
        match self.dialect {
            Dialect::Postgres => {
                let _ = write!(self.stmt.sql, "${}", self.stmt.params.len());
            }
            Dialect::Sqlite => self.stmt.sql.push('?'),
        }
    }

    fn column(&mut self, field: usize) {
        self.push(&quote(&self.model.fields[field].column));
    }

    fn columns(&self, fields: &[usize]) -> String {
        fields.iter().map(|&field| quote(&self.model.fields[field].column)).collect::<Vec<_>>().join(", ")
    }

    fn all_columns(&self) -> String {
        self.model.fields.iter().map(|field| quote(&field.column)).collect::<Vec<_>>().join(", ")
    }

    fn table(&self) -> String {
        quote(&self.model.table)
    }

    fn where_clause(&mut self, filter: &Filter) {
        if *filter != Filter::All {
            self.push(" WHERE ");
            self.filter(filter);
        }
    }

    fn filter(&mut self, filter: &Filter) {
        match filter {
            Filter::All => self.push("1 = 1"),
            Filter::And(parts) if parts.is_empty() => self.push("1 = 1"),
            Filter::Or(parts) if parts.is_empty() => self.push("1 = 0"),
            Filter::And(parts) => self.group(parts, " AND "),
            Filter::Or(parts) => self.group(parts, " OR "),
            Filter::Not(inner) => {
                self.push("NOT (");
                self.filter(inner);
                self.push(")");
            }
            Filter::Null { field, negated } => {
                self.column(*field);
                self.push(if *negated { " IS NOT NULL" } else { " IS NULL" });
            }
            Filter::Compare { field, op, value } => {
                self.column(*field);
                if !matches!(op, CmpOp::Eq | CmpOp::Ne) {
                    self.collate(*field);
                }
                self.push(match op {
                    CmpOp::Eq => " = ",
                    CmpOp::Ne => " <> ",
                    CmpOp::Lt => " < ",
                    CmpOp::Lte => " <= ",
                    CmpOp::Gt => " > ",
                    CmpOp::Gte => " >= ",
                });
                self.param(value.clone(), self.model.fields[*field].kind);
            }
            Filter::In { field, values, negated } => self.membership(*field, values, *negated),
            Filter::Text { field, op, value, insensitive } => self.text(*field, *op, value, *insensitive),
        }
    }

    fn group(&mut self, parts: &[Filter], separator: &str) {
        self.push("(");
        for (index, part) in parts.iter().enumerate() {
            if index > 0 {
                self.push(separator);
            }
            self.filter(part);
        }
        self.push(")");
    }

    fn membership(&mut self, field: usize, values: &[Value], negated: bool) {
        if values.is_empty() && !negated {
            self.push("1 = 0");
            return;
        }

        self.column(field);
        if values.is_empty() {
            // As with a non-empty list, a null column never matches.
            self.push(" IS NOT NULL");
            return;
        }

        self.push(if negated { " NOT IN (" } else { " IN (" });
        let kind = self.model.fields[field].kind;
        for (index, value) in values.iter().enumerate() {
            if index > 0 {
                self.push(", ");
            }
            self.param(value.clone(), kind);
        }
        self.push(")");
    }

    /// Case-sensitive matching is LIKE on Postgres and GLOB on SQLite, whose LIKE ignores ASCII
    /// case. Ignoring case never relies on the server's case rules, which differ by backend and
    /// locale: every character of the pattern becomes a class of its case variants (see
    /// `casefold`), as a regular expression on Postgres and a GLOB on SQLite.
    fn text(&mut self, field: usize, op: TextOp, value: &str, insensitive: bool) {
        let (open_start, open_end) = match op {
            TextOp::Equals => (false, false),
            TextOp::Contains => (true, true),
            TextOp::StartsWith => (false, true),
            TextOp::EndsWith => (true, false),
        };

        self.column(field);
        let pattern = match (self.dialect, insensitive) {
            (Dialect::Postgres, true) => {
                self.push(" ~ ");
                let start = if open_start { "" } else { "^" };
                let end = if open_end { "" } else { "$" };
                format!("{start}{}{end}", regex_classes(value))
            }
            (Dialect::Postgres, false) => {
                self.push(" LIKE ");
                let start = if open_start { "%" } else { "" };
                let end = if open_end { "%" } else { "" };
                format!("{start}{}{end}", escape_like(value))
            }
            (Dialect::Sqlite, _) => {
                self.push(" GLOB ");
                let start = if open_start { "*" } else { "" };
                let end = if open_end { "*" } else { "" };
                let body = if insensitive { glob_classes(value) } else { escape_glob(value) };
                format!("{start}{body}{end}")
            }
        };

        self.param(Value::Text(pattern), Kind::Text);
        if self.dialect == Dialect::Postgres && !insensitive {
            self.push(" ESCAPE '\\'");
        }
    }

    /// Postgres orders and compares text by the database's locale unless told otherwise; the
    /// `C` collation is code point order, which every other backend uses.
    fn collate(&mut self, field: usize) {
        if self.dialect == Dialect::Postgres && self.model.fields[field].kind == Kind::Text {
            self.push(" COLLATE \"C\"");
        }
    }

    fn order(&mut self, order: &[(usize, Direction)]) {
        self.push(" ORDER BY ");
        for (index, &(field, direction)) in order.iter().enumerate() {
            if index > 0 {
                self.push(", ");
            }
            self.column(field);
            self.collate(field);
            // Nulls sort as the largest value everywhere, which is Postgres's default.
            self.push(if direction == Direction::Asc { " ASC NULLS LAST" } else { " DESC NULLS FIRST" });
        }
    }

    fn assignments(&mut self, changes: &[Change], qualify: bool) {
        for (index, change) in changes.iter().enumerate() {
            if index > 0 {
                self.push(", ");
            }

            let field = change.field();
            self.column(field);
            self.push(" = ");
            match change {
                Change::Set(_, value) => self.param(value.clone(), self.model.fields[field].kind),
                Change::Arith(_, op, operand) if self.dialect == Dialect::Sqlite => {
                    self.checked_arith(field, *op, operand, qualify);
                }
                Change::Arith(_, op, operand) => self.arith(field, *op, operand, qualify),
            }
        }
    }

    /// SQLite turns an integer overflow into a float and lets a float reach infinity; Postgres and
    /// the other backends fail instead. `abs()` of the smallest integer is SQLite's only way to raise
    /// an error from an expression. It reads the column so it is not evaluated up front.
    fn checked_arith(&mut self, field: usize, op: Arith, operand: &Value, qualify: bool) {
        let column = self.column_ref(field, qualify);

        self.push("CASE WHEN ");
        if self.model.fields[field].kind == Kind::Int {
            self.push("typeof(");
            self.arith(field, op, operand, qualify);
            self.push(") IN ('integer', 'null')");
        } else {
            self.push(&format!("{column} IS NULL OR abs("));
            self.arith(field, op, operand, qualify);
            self.push(") <= 1.7976931348623157e308");
        }

        self.push(" THEN ");
        self.arith(field, op, operand, qualify);
        self.push(&format!(" ELSE abs(({column} IS NOT NULL) - 9223372036854775807 - 2) END"));
    }

    /// The column, prefixed with the table where an upsert's `excluded` row is also in scope.
    fn column_ref(&self, field: usize, qualify: bool) -> String {
        let column = quote(&self.model.fields[field].column);
        if qualify { format!("{}.{column}", self.table()) } else { column }
    }

    fn arith(&mut self, field: usize, op: Arith, operand: &Value, qualify: bool) {
        let kind = self.model.fields[field].kind;
        let is_float = kind == Kind::Float;

        if is_float {
            self.push("(");
        }
        self.push(&self.column_ref(field, qualify));
        self.push(match op {
            Arith::Increment => " + ",
            Arith::Decrement => " - ",
            Arith::Multiply => " * ",
            Arith::Divide => " / ",
        });
        self.param(operand.clone(), kind);
        if is_float {
            // Turns a negative zero into zero: SQLite cannot store one, so none is stored.
            self.push(") + 0");
        }
    }

    fn returning(&mut self) {
        self.push(" RETURNING ");
        self.push(&self.all_columns());
    }

    fn values(&mut self, fields: &[usize], rows: &[&Row]) {
        for (row_index, row) in rows.iter().enumerate() {
            self.push(if row_index == 0 { "(" } else { ", (" });
            for (index, &field) in fields.iter().enumerate() {
                if index > 0 {
                    self.push(", ");
                }
                self.param(row[field].clone(), self.model.fields[field].kind);
            }
            self.push(")");
        }
    }
}

fn escape_like(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        if matches!(character, '%' | '_' | '\\') {
            escaped.push('\\');
        }
        escaped.push(character);
    }

    escaped
}

fn escape_glob(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        if matches!(character, '*' | '?' | '[') {
            escaped.extend(['[', character, ']']);
        } else {
            escaped.push(character);
        }
    }

    escaped
}

/// `text` as a GLOB in which each character also matches its other cases.
fn glob_classes(text: &str) -> String {
    let mut pattern = String::with_capacity(text.len() * 4);
    for character in text.chars() {
        match casefold::variants(character).as_slice() {
            [single] => pattern.push_str(&escape_glob(&single.to_string())),
            // Case variants are letters and signs, never `]`, `^` or `-`, so no escaping inside.
            variants => {
                pattern.push('[');
                pattern.extend(variants);
                pattern.push(']');
            }
        }
    }

    pattern
}

/// `text` as a Postgres regular expression in which each character also matches its other cases.
fn regex_classes(text: &str) -> String {
    let mut pattern = String::with_capacity(text.len() * 4);
    for character in text.chars() {
        match casefold::variants(character).as_slice() {
            [single] => push_regex_literal(&mut pattern, *single),
            variants => {
                pattern.push('[');
                for &variant in variants {
                    push_regex_literal(&mut pattern, variant);
                }
                pattern.push(']');
            }
        }
    }

    pattern
}

/// Only ASCII punctuation gets a backslash. Letters, digits and anything outside ASCII are never
/// special, and `\` before some of them is an escape such as `\d`.
fn push_regex_literal(pattern: &mut String, character: char) {
    if character.is_ascii() && !character.is_ascii_alphanumeric() {
        pattern.push('\\');
    }
    pattern.push(character);
}

pub fn select(dialect: Dialect, model: &Model, find: &Find) -> Stmt {
    let mut builder = Builder::new(dialect, model);
    builder.push(&format!("SELECT {} FROM {}", builder.all_columns(), builder.table()));
    builder.where_clause(&find.filter);
    builder.order(&find.full_order(model));

    let clamp = |count: u64| count.min(i64::MAX as u64);
    match find.take {
        Some(take) => builder.push(&format!(" LIMIT {}", clamp(take))),
        // SQLite has no OFFSET without a LIMIT.
        None if dialect == Dialect::Sqlite && find.skip > 0 => builder.push(" LIMIT -1"),
        None => {}
    }
    if find.skip > 0 {
        builder.push(&format!(" OFFSET {}", clamp(find.skip)));
    }

    builder.stmt
}

pub fn count(dialect: Dialect, model: &Model, filter: &Filter) -> Stmt {
    let mut builder = Builder::new(dialect, model);
    builder.push(&format!("SELECT COUNT(*) FROM {}", builder.table()));
    builder.where_clause(filter);

    builder.stmt
}

/// One statement per chunk of rows. Rows that leave the auto field to the database are kept
/// apart from rows that set it, since the two have different column lists.
pub fn insert(dialect: Dialect, model: &Model, rows: &[Row], skip_duplicates: bool) -> Vec<Stmt> {
    let auto = model.auto_field();
    let (generated, given): (Vec<&Row>, Vec<&Row>) =
        rows.iter().partition(|row| auto.is_some_and(|auto| row[auto].is_null()));

    let mut statements = Vec::new();
    for (group, omitted_field) in [(given, None), (generated, auto)] {
        let fields: Vec<usize> = (0..model.fields.len()).filter(|&field| Some(field) != omitted_field).collect();
        let rows_per_statement = (MAX_PARAMS / fields.len().max(1)).clamp(1, 1000);

        for chunk in group.chunks(rows_per_statement) {
            let mut builder = Builder::new(dialect, model);
            builder.push(&format!("INSERT INTO {} ({}) VALUES ", builder.table(), builder.columns(&fields)));
            builder.values(&fields, chunk);
            if skip_duplicates {
                builder.push(" ON CONFLICT DO NOTHING");
            }
            builder.returning();
            statements.push(builder.stmt);
        }
    }

    statements
}

pub fn update(dialect: Dialect, model: &Model, filter: &Filter, changes: &[Change], output: Output) -> Stmt {
    let mut builder = Builder::new(dialect, model);
    builder.push(&format!("UPDATE {} SET ", builder.table()));
    builder.assignments(changes, false);
    builder.where_clause(filter);
    if output == Output::Rows {
        builder.returning();
    }

    builder.stmt
}

pub fn delete(dialect: Dialect, model: &Model, filter: &Filter, output: Output) -> Stmt {
    let mut builder = Builder::new(dialect, model);
    builder.push(&format!("DELETE FROM {}", builder.table()));
    builder.where_clause(filter);
    if output == Output::Rows {
        builder.returning();
    }

    builder.stmt
}

pub fn upsert(dialect: Dialect, model: &Model, key: usize, create: &Row, changes: &[Change]) -> Stmt {
    let omitted_field = model.auto_field().filter(|&auto| create[auto].is_null());
    let fields: Vec<usize> = (0..model.fields.len()).filter(|&field| Some(field) != omitted_field).collect();
    let conflict_fields = &model.keys[key];

    let mut builder = Builder::new(dialect, model);
    builder.push(&format!("INSERT INTO {} ({}) VALUES ", builder.table(), builder.columns(&fields)));
    builder.values(&fields, &[create]);
    builder.push(&format!(" ON CONFLICT ({}) DO UPDATE SET ", builder.columns(conflict_fields)));

    if changes.is_empty() {
        // A no-op assignment, so RETURNING still yields the existing row.
        let column = quote(&model.fields[conflict_fields[0]].column);
        builder.push(&format!("{column} = excluded.{column}"));
    } else {
        builder.assignments(changes, true);
    }
    builder.returning();

    builder.stmt
}

fn type_name(dialect: Dialect, kind: Kind) -> &'static str {
    match (dialect, kind) {
        (Dialect::Postgres, Kind::Int) => "BIGINT",
        (Dialect::Postgres, Kind::Float) => "DOUBLE PRECISION",
        (Dialect::Postgres, Kind::Bool) => "BOOLEAN",
        (Dialect::Postgres, Kind::Bytes) => "BYTEA",
        (Dialect::Postgres, Kind::Json) => "JSONB",
        (Dialect::Postgres, Kind::Timestamp) => "TIMESTAMPTZ",
        (Dialect::Postgres, Kind::Uuid) => "UUID",
        (Dialect::Sqlite, Kind::Int | Kind::Bool) => "INTEGER",
        (Dialect::Sqlite, Kind::Float) => "REAL",
        (Dialect::Sqlite, Kind::Bytes) => "BLOB",
        (Dialect::Postgres, Kind::Text) | (Dialect::Sqlite, Kind::Text | Kind::Json | Kind::Timestamp | Kind::Uuid) => {
            "TEXT"
        }
    }
}

/// A default inlined into DDL, where parameters are not allowed.
fn literal(dialect: Dialect, value: &Value) -> Option<String> {
    let quoted = |text: &str| format!("'{}'", text.replace('\'', "''"));

    Some(match (value, dialect) {
        (Value::Null, _) => "NULL".into(),
        (Value::Int(number), _) => number.to_string(),
        (Value::Float(number), _) if number.is_finite() => format!("{number:?}"),
        (Value::Float(_), _) => return None,
        (Value::Bool(true), Dialect::Postgres) => "TRUE".into(),
        (Value::Bool(false), Dialect::Postgres) => "FALSE".into(),
        (Value::Bool(flag), Dialect::Sqlite) => u8::from(*flag).to_string(),
        (Value::Text(text), _) => quoted(text),
        (Value::Bytes(bytes), Dialect::Postgres) => format!("'\\x{}'::bytea", hex(bytes)),
        (Value::Bytes(bytes), Dialect::Sqlite) => format!("X'{}'", hex(bytes)),
        (Value::Json(document), Dialect::Postgres) => format!("{}::jsonb", quoted(&document.to_string())),
        (Value::Json(document), Dialect::Sqlite) => quoted(&document.to_string()),
        (Value::Timestamp(timestamp), _) => quoted(&format_timestamp(timestamp)),
        (Value::Uuid(uuid), _) => quoted(&uuid.to_string()),
    })
}

fn hex(bytes: &[u8]) -> String {
    let mut digits = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(digits, "{byte:02x}");
    }

    digits
}

pub(super) fn column_definition(dialect: Dialect, model: &Model, field_index: usize) -> String {
    let field = &model.fields[field_index];
    let mut definition = format!("{} {}", quote(&field.column), type_name(dialect, field.kind));

    if dialect == Dialect::Postgres && field.kind == Kind::Text {
        // Queries already ask for this collation; declaring it lets an index serve them.
        definition.push_str(" COLLATE \"C\"");
    }
    if field.auto {
        definition.push_str(match dialect {
            Dialect::Postgres => " GENERATED BY DEFAULT AS IDENTITY",
            // AUTOINCREMENT stops SQLite from reusing the ids of deleted rows.
            Dialect::Sqlite => " PRIMARY KEY AUTOINCREMENT",
        });
    }
    if !field.nullable {
        definition.push_str(" NOT NULL");
    }

    // An identity column takes its value from the database; Postgres rejects a DEFAULT beside it,
    // and the model's `0` only means "assign one".
    let default = model.defaults[field_index].as_ref().filter(|_| !field.auto);
    if let Some(default) = default.and_then(|value| literal(dialect, value)) {
        let _ = write!(definition, " DEFAULT {default}");
    }

    definition
}

pub fn create_table(dialect: Dialect, model: &Model) -> String {
    let mut definitions: Vec<String> =
        (0..model.fields.len()).map(|field| column_definition(dialect, model, field)).collect();

    // SQLite only accepts AUTOINCREMENT on a column that declares the primary key itself.
    let is_key_inline = dialect == Dialect::Sqlite && model.auto_field().is_some();
    if !is_key_inline {
        let columns: Vec<String> =
            model.primary_key().iter().map(|&field| quote(&model.fields[field].column)).collect();
        definitions.push(format!("PRIMARY KEY ({})", columns.join(", ")));
    }

    format!("CREATE TABLE {} ({})", quote(&model.table), definitions.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::Schema;
    use serde_json::json;

    fn schema() -> Schema {
        Schema::from_json(
            br#"{"models":[{"name":"Warn","table":"warns","primary_key":["id"],"unique":[["guild_id","case"]],"indexes":[["user_id"]],"fields":[
                {"name":"id","column":"id","kind":"int","auto":true},
                {"name":"guild_id","column":"guild_id","kind":"int"},
                {"name":"case","column":"case","kind":"int"},
                {"name":"user_id","column":"user_id","kind":"int"},
                {"name":"reason","column":"reason","kind":"text","nullable":true,"default":"none given"}]}]}"#,
        )
        .unwrap()
    }

    #[test]
    fn builds_postgres_select() {
        let schema = schema();
        let model = schema.model("Warn").unwrap();
        let find = Find {
            filter: Filter::parse(
                model,
                Some(&json!({"guild_id": 1, "reason": {"contains": "Ab 5%", "mode": "insensitive"}})),
            )
            .unwrap(),
            order: Find::parse_order(model, Some(&json!({"case": "desc", "reason": "asc"}))).unwrap(),
            skip: 5,
            take: Some(10),
        };
        let stmt = select(Dialect::Postgres, model, &find);
        assert_eq!(
            stmt.sql,
            r#"SELECT "id", "guild_id", "case", "user_id", "reason" FROM "warns" WHERE ("guild_id" = $1 AND "reason" ~ $2) ORDER BY "case" DESC NULLS FIRST, "reason" COLLATE "C" ASC NULLS LAST, "id" ASC NULLS LAST LIMIT 10 OFFSET 5"#
        );
        assert_eq!(stmt.params[1].0, Value::Text(r"[Aa][Bb]\ 5\%".into()));
    }

    #[test]
    fn postgres_like_escapes_wildcards() {
        let schema = schema();
        let model = schema.model("Warn").unwrap();
        let filter =
            Filter::parse(model, Some(&json!({"reason": {"starts_with": r"50%_\"}, "case": {"gt": 1}}))).unwrap();
        let stmt = count(Dialect::Postgres, model, &filter);
        assert_eq!(stmt.sql, r#"SELECT COUNT(*) FROM "warns" WHERE ("case" > $1 AND "reason" LIKE $2 ESCAPE '\')"#);
        assert_eq!(stmt.params[1].0, Value::Text(r"50\%\_\\%".into()));
        let filter = Filter::parse(model, Some(&json!({"reason": {"lt": "b"}}))).unwrap();
        assert_eq!(
            count(Dialect::Postgres, model, &filter).sql,
            r#"SELECT COUNT(*) FROM "warns" WHERE "reason" COLLATE "C" < $1"#
        );
    }

    #[test]
    fn identity_columns_get_no_default() {
        let schema = Schema::from_json(
            br#"{"models":[{"name":"Note","table":"notes","primary_key":["id"],"fields":[
                {"name":"id","column":"id","kind":"int","auto":true,"default":0},
                {"name":"body","column":"body","kind":"text","default":""}]}]}"#,
        )
        .unwrap();
        let model = schema.model("Note").unwrap();
        for (dialect, body) in [
            (Dialect::Postgres, r#""body" TEXT COLLATE "C" NOT NULL DEFAULT ''"#),
            (Dialect::Sqlite, r#""body" TEXT NOT NULL DEFAULT ''"#),
        ] {
            let sql = create_table(dialect, model);
            assert!(!sql.contains("DEFAULT 0"), "{sql}");
            assert!(sql.contains(body), "{sql}");
        }
    }

    #[test]
    fn sqlite_uses_glob_for_case_sensitive_matching() {
        let schema = schema();
        let model = schema.model("Warn").unwrap();
        let find = Find {
            filter: Filter::parse(model, Some(&json!({"reason": {"starts_with": "a*"}}))).unwrap(),
            skip: 2,
            ..Find::default()
        };
        let stmt = select(Dialect::Sqlite, model, &find);
        assert!(stmt.sql.contains(r#""reason" GLOB ?"#), "{}", stmt.sql);
        assert!(stmt.sql.ends_with("LIMIT -1 OFFSET 2"));
        assert_eq!(stmt.params[0].0, Value::Text("a[*]*".into()));
    }

    #[test]
    fn insensitive_matching_spells_out_case_variants() {
        let schema = schema();
        let model = schema.model("Warn").unwrap();
        let filter = Filter::parse(model, Some(&json!({"reason": {"equals": "Spé*", "mode": "insensitive"}}))).unwrap();
        let postgres = count(Dialect::Postgres, model, &filter);
        assert_eq!(postgres.sql, r#"SELECT COUNT(*) FROM "warns" WHERE "reason" ~ $1"#);
        // The long s folds to s, as in Unicode case folding.
        assert_eq!(postgres.params[0].0, Value::Text(r"^[Ssſ][Pp][Éé]\*$".into()));
        let sqlite = count(Dialect::Sqlite, model, &filter);
        assert_eq!(sqlite.sql, r#"SELECT COUNT(*) FROM "warns" WHERE "reason" GLOB ?"#);
        assert_eq!(sqlite.params[0].0, Value::Text("[Ssſ][Pp][Éé][*]".into()));
    }

    #[test]
    fn sqlite_arithmetic_fails_instead_of_overflowing_into_a_float() {
        let schema = schema();
        let model = schema.model("Warn").unwrap();
        let changes = Change::parse(model, &json!({"user_id": {"increment": 1}})).unwrap();
        let stmt = update(Dialect::Sqlite, model, &Filter::All, &changes, Output::Count);
        assert_eq!(
            stmt.sql,
            r#"UPDATE "warns" SET "user_id" = CASE WHEN typeof("user_id" + ?) IN ('integer', 'null') THEN "user_id" + ? ELSE abs(("user_id" IS NOT NULL) - 9223372036854775807 - 2) END"#
        );
        assert_eq!(stmt.params.len(), 2);
        let postgres = update(Dialect::Postgres, model, &Filter::All, &changes, Output::Count);
        assert_eq!(postgres.sql, r#"UPDATE "warns" SET "user_id" = "user_id" + $1"#);
    }

    #[test]
    fn builds_upsert_with_arithmetic() {
        let schema = schema();
        let model = schema.model("Warn").unwrap();
        let row = vec![Value::Null, Value::Int(1), Value::Int(7), Value::Int(9), Value::Null];
        let changes = Change::parse(model, &json!({"user_id": {"increment": 1}})).unwrap();
        let stmt = upsert(Dialect::Postgres, model, 1, &row, &changes);
        assert_eq!(
            stmt.sql,
            r#"INSERT INTO "warns" ("guild_id", "case", "user_id", "reason") VALUES ($1, $2, $3, $4) ON CONFLICT ("guild_id", "case") DO UPDATE SET "user_id" = "warns"."user_id" + $5 RETURNING "id", "guild_id", "case", "user_id", "reason""#
        );
    }

    #[test]
    fn creates_tables_per_dialect() {
        let schema = schema();
        let model = schema.model("Warn").unwrap();
        assert_eq!(
            create_table(Dialect::Sqlite, model),
            r#"CREATE TABLE "warns" ("id" INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL, "guild_id" INTEGER NOT NULL, "case" INTEGER NOT NULL, "user_id" INTEGER NOT NULL, "reason" TEXT DEFAULT 'none given')"#
        );
        assert!(
            create_table(Dialect::Postgres, model).contains(r#""id" BIGINT GENERATED BY DEFAULT AS IDENTITY NOT NULL"#)
        );
        assert!(create_table(Dialect::Postgres, model).ends_with(r#"PRIMARY KEY ("id"))"#));
    }
}
