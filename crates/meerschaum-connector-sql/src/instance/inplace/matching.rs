//! Join keys, assignment casts and type-sensitive NULL comparisons.

use super::super::{SqlConnector, data};
use crate::dtypes::cast_dtype;
use crate::flavor::{DriverFamily, Flavor};
use crate::ident::sql_item_name;
use crate::pipe::SqlPipe;
use crate::queries::update::{
    changed_only_comparable, changed_only_new_value, get_null_replacement,
    null_replacement_applies, null_safe_equals,
};
use indexmap::IndexMap;

pub(super) type Columns = IndexMap<String, String>;

/// Oracle CHAR comparisons consult the original declaration, even after a staged cast.
#[derive(Clone, Copy)]
pub(super) struct StagedColumns<'a> {
    pub(super) flavor: Flavor,
    pub(super) original: &'a Columns,
    pub(super) converted: &'a Columns,
}

impl StagedColumns<'_> {
    pub(super) fn column_type(&self, col: &str, cols_types: &Columns) -> String {
        let flavor = self.flavor;
        let new_cols_types = self.original;
        if flavor == Flavor::Oracle
            && new_cols_types
                .get(col)
                .is_some_and(|t| t.eq_ignore_ascii_case("char"))
        {
            return new_cols_types[col].clone();
        }
        cols_types.get(col).cloned().unwrap_or_default()
    }
}

impl SqlConnector {
    pub(super) async fn inplace_match_keys(
        &self,
        sp: &SqlPipe,
        primary_key: Option<String>,
        dt_col: Option<&String>,
        upsert: bool,
        new_cols: &Columns,
        backtrack_cols_types: &Columns,
    ) -> Columns {
        let flavor = self.flavor;
        match &primary_key {
            None => data::columns_map(sp)
                .into_iter()
                .filter(|(k, c)| {
                    k != "value" && backtrack_cols_types.contains_key(c) && new_cols.contains_key(c)
                })
                .map(|(_, c)| {
                    let t = new_cols.get(&c).cloned().unwrap_or_default();
                    (c, t)
                })
                .collect(),
            Some(pk) => {
                let mut m = IndexMap::new();
                // An upsert conflicts on the table's own unique key. A partitioned table (a
                // hypertable, native partitions) folds the datetime column into its primary
                // key, so `(pk)` alone matches no unique index there: use `(dt, pk)` when that
                // is the key, as the frame path does (`sync.rs`, `partition_upsert`).
                if upsert
                    && flavor.driver_family() == DriverFamily::Postgres
                    && let Some(dt) = dt_col.filter(|dt| {
                        *dt != pk
                            && backtrack_cols_types.contains_key(*dt)
                            && new_cols.contains_key(*dt)
                    })
                    && Box::pin(self.upsert_conflict_target(sp, std::slice::from_ref(pk)))
                        .await
                        .is_none()
                    && Box::pin(self.upsert_conflict_target(sp, &[dt.clone(), pk.clone()]))
                        .await
                        .is_some()
                {
                    m.insert(dt.clone(), new_cols.get(dt).cloned().unwrap_or_default());
                }
                m.insert(pk.clone(), new_cols.get(pk).cloned().unwrap_or_default());
                m
            }
        }
    }
}

pub(super) struct MatchSql {
    pub(super) projection: String,
    pub(super) indexed_match: String,
    pub(super) matching_columns: String,
}

pub(super) struct RowMatch<'a> {
    pub(super) sp: &'a SqlPipe,
    pub(super) upsert: bool,
    pub(super) staged: StagedColumns<'a>,
    pub(super) backtrack: &'a Columns,
    pub(super) on_cols: &'a Columns,
}

impl RowMatch<'_> {
    pub(super) fn expressions(
        &self,
        new_cols: &Columns,
        common_cols: &[String],
        a_new: &str,
        a_bt: &str,
    ) -> MatchSql {
        let sp = self.sp;
        let upsert = self.upsert;
        let flavor = self.staged.flavor;
        let on_cols = self.on_cols;
        let new_cols_types = self.staged.converted;
        let backtrack_cols_types = self.backtrack;
        let get_col_typ = |col: &str, types: &Columns| self.staged.column_type(col, types);
        let q = |c: &str| sql_item_name(c, flavor, None);
        let null_replace_new_cols_str = format!(
            "\n    {}",
            new_cols
                .keys()
                .map(|col| {
                    let typ = get_col_typ(col, new_cols_types);
                    if (upsert && sp.upsert_changed_only() && flavor.supports_upsert_changed_only())
                        || !null_replacement_applies(&typ, Some(flavor))
                    {
                        // A type the stand-in is not a value of keeps its NULLs (the
                        // comparisons below are NULL-safe for it).
                        format!("{a_new}.{} AS {}", q(col), q(col))
                    } else {
                        format!(
                            "COALESCE({a_new}.{}, {}) AS {}",
                            q(col),
                            get_null_replacement(&get_col_typ(col, new_cols_types), Some(flavor)),
                            q(col)
                        )
                    }
                })
                .collect::<Vec<_>>()
                .join(",\n    ")
        );
        let indexed_match = if upsert && !sp.null_indices() {
            // Ordinary conflict keys keep the no-op check eligible for an index lookup.
            format!(
                "{}\n    AND\n    ",
                on_cols
                    .keys()
                    .map(|column| {
                        let value = upsert_comparable_value(
                            &format!("{a_new}.{}", q(column)),
                            &get_col_typ(column, new_cols_types),
                            &get_col_typ(column, backtrack_cols_types),
                            flavor,
                        );
                        format!("{value} = {a_bt}.{}", q(column))
                    })
                    .collect::<Vec<_>>()
                    .join(" AND ")
            )
        } else {
            String::new()
        };
        let matching_columns = common_cols
            .iter()
            .map(|c| {
                if upsert {
                    let new = format!("{a_new}.{}", q(c));
                    let old = format!("{a_bt}.{}", q(c));
                    let target_type = get_col_typ(c, backtrack_cols_types);
                    let mut new_value = upsert_comparable_value(
                        &new,
                        &get_col_typ(c, new_cols_types),
                        &target_type,
                        flavor,
                    );
                    let mut old_value =
                        upsert_comparable_value(&old, &target_type, &target_type, flavor);
                    // Value columns compare as the guard does (key columns match as above);
                    // the new value is converted to the stored type as its assignment does.
                    let source_type = get_col_typ(c, new_cols_types);
                    if !null_replacement_applies(&target_type, Some(flavor))
                        || !null_replacement_applies(&source_type, Some(flavor))
                    {
                        // A type without an exact `=` (`point`, `xml`) or compared exactly by
                        // its text (an enum, `interval`).
                        return format!(
                            "({})",
                            null_safe_equals(&new, &old, &source_type, &target_type, Some(flavor))
                        );
                    }
                    if sp.upsert_changed_only()
                        && flavor.supports_upsert_changed_only()
                        && !on_cols.contains_key(c)
                    {
                        let assigned = changed_only_new_value(
                            &new,
                            &get_col_typ(c, new_cols_types),
                            &target_type,
                        );
                        new_value = changed_only_comparable(&assigned, &target_type);
                        old_value = changed_only_comparable(&old, &target_type);
                    }
                    return format!(
                        "({new_value} = {old_value} OR ({new} IS NULL AND {old} IS NULL))"
                    );
                }
                let (new_type, old_type) = (
                    get_col_typ(c, new_cols_types),
                    get_col_typ(c, backtrack_cols_types),
                );
                if !null_replacement_applies(&new_type, Some(flavor))
                    || !null_replacement_applies(&old_type, Some(flavor))
                {
                    return format!(
                        "    {} ",
                        null_safe_equals(
                            &format!("{a_new}.{}", q(c)),
                            &format!("{a_bt}.{}", q(c)),
                            &new_type,
                            &old_type,
                            Some(flavor),
                        )
                    );
                }
                format!(
                    "    COALESCE({a_new}.{}, {})\n        =\n        COALESCE({a_bt}.{}, {}) ",
                    q(c),
                    get_null_replacement(&new_type, Some(flavor)),
                    q(c),
                    get_null_replacement(&old_type, Some(flavor)),
                )
            })
            .collect::<Vec<_>>()
            .join("\n    AND\n    ");
        MatchSql {
            projection: null_replace_new_cols_str,
            indexed_match,
            matching_columns,
        }
    }
}

/// Compare the value after its destination assignment cast; PostgreSQL JSON needs JSONB equality.
pub(super) fn upsert_comparable_value(
    expression: &str,
    source_type: &str,
    target_type: &str,
    flavor: Flavor,
) -> String {
    let json_equality = flavor.driver_family() == DriverFamily::Postgres
        && target_type.eq_ignore_ascii_case("json");
    if source_type.eq_ignore_ascii_case(target_type) && !json_equality {
        return expression.to_string();
    }
    let text_affinity = ["CHAR", "CLOB", "TEXT"]
        .iter()
        .any(|name| target_type.to_uppercase().contains(name));
    if matches!(flavor, Flavor::Sqlite | Flavor::Geopackage) {
        return if text_affinity {
            format!(
                "CASE WHEN typeof({expression}) IN ('integer', 'real') THEN CAST({expression} AS TEXT) ELSE {expression} END"
            )
        } else {
            expression.to_string()
        };
    }
    if matches!(flavor, Flavor::Mysql | Flavor::Mariadb) {
        // MySQL's legacy CAST mappings can round floats or truncate long text.
        return if text_affinity {
            format!("CAST({expression} AS CHAR)")
        } else {
            expression.to_string()
        };
    }
    let target = if json_equality {
        "JSONB"
    } else {
        cast_dtype(Some(flavor), &target_type.to_uppercase()).unwrap_or(target_type)
    };
    if source_type.eq_ignore_ascii_case(target) {
        expression.to_string()
    } else {
        format!("CAST({expression} AS {})", target.replace('_', " "))
    }
}
