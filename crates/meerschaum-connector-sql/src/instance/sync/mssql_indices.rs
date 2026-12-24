//! SQL Server refuses to change the type of an indexed column: the indices of the column are
//! dropped before the change and created again after it, in the same transaction. A column whose
//! new type cannot be an index key (`NVARCHAR(MAX)`) stays out of the keys, as in a new table.

use indexmap::IndexMap;

use crate::ident::sql_item_name;
use crate::pipe::SqlPipe;
use crate::queries::index::is_non_indexable_col;

use super::super::{Flavor, SqlConnector, frame_docs, kv_int, kv_str};
use super::schema::ExplicitColumnAlter;

/// One index of a table as `sys.indexes` describes it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Index {
    name: String,
    unique: bool,
    clustered: bool,
    /// `(column, descending)` in key order.
    keys: Vec<(String, bool)>,
    included: Vec<String>,
    filter: Option<String>,
    /// The partition scheme and its column.
    partitions: Option<(String, String)>,
    compression: Option<String>,
}

impl Index {
    fn covers(&self, columns: &[&str]) -> bool {
        let named = |name: &str| columns.iter().any(|c| c.eq_ignore_ascii_case(name));
        self.keys.iter().any(|(name, _)| named(name))
            || self.included.iter().any(|name| named(name))
            || self.partitions.iter().any(|(_, name)| named(name))
    }

    fn drop_query(&self, table: &str) -> String {
        format!("DROP INDEX {} ON {table}", quoted(&self.name))
    }

    fn create_query(&self, table: &str) -> String {
        let list = |names: Vec<String>| names.join(", ");
        let mut query = format!(
            "CREATE {}{}INDEX {} ON {table} ({})",
            if self.unique { "UNIQUE " } else { "" },
            if self.clustered { "CLUSTERED " } else { "" },
            quoted(&self.name),
            list(
                self.keys
                    .iter()
                    .map(|(name, descending)| {
                        format!("{}{}", quoted(name), if *descending { " DESC" } else { "" })
                    })
                    .collect()
            ),
        );
        if !self.included.is_empty() {
            let included = self.included.iter().map(|name| quoted(name)).collect();
            query.push_str(&format!(" INCLUDE ({})", list(included)));
        }
        if let Some(filter) = &self.filter {
            query.push_str(&format!(" WHERE {filter}"));
        }
        if let Some(compression) = &self.compression {
            query.push_str(&format!(" WITH (DATA_COMPRESSION = {compression})"));
        }
        if let Some((scheme, column)) = &self.partitions {
            query.push_str(&format!(" ON {}({})", quoted(scheme), quoted(column)));
        }
        query
    }
}

fn quoted(name: &str) -> String {
    sql_item_name(name, Flavor::Mssql, None)
}

/// What a change of column types does to the indices of a table.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct IndexChange {
    /// The statements to run before the change.
    pub(super) drop: Vec<String>,
    /// The statements to run after it.
    pub(super) create: Vec<String>,
    /// What the created indices no longer cover, in words.
    pub(super) warnings: Vec<String>,
}

/// The statements to run around the change of `columns` (name and new database type). The
/// clustered index goes last and comes back first, so that the others are built once.
///
/// A column that can no longer be a key is left out of an index, and an index of no other column
/// stays dropped. A unique index is not narrowed (it would refuse valid rows) nor given up (it
/// would admit duplicates): the change is an error naming it, and nothing is altered. A unique
/// constraint or a primary key ends the same way, by SQL Server's own refusal.
fn statements(
    table: &str,
    mut indices: Vec<Index>,
    columns: &IndexMap<String, String>,
) -> Result<IndexChange, String> {
    let names: Vec<&str> = columns.keys().map(String::as_str).collect();
    let refused: Vec<&str> = names
        .iter()
        .copied()
        .filter(|name| is_non_indexable_col(name, columns, Flavor::Mssql))
        .collect();
    indices.retain(|index| index.covers(&names));
    indices.sort_by_key(|index| !index.clustered);
    let mut change = IndexChange {
        drop: indices
            .iter()
            .rev()
            .map(|index| index.drop_query(table))
            .collect(),
        ..Default::default()
    };
    for mut index in indices {
        let (lost, keys): (Vec<_>, Vec<_>) = std::mem::take(&mut index.keys)
            .into_iter()
            .partition(|(key, _)| refused.iter().any(|name| name.eq_ignore_ascii_case(key)));
        index.keys = keys;
        if !lost.is_empty() {
            let lost: Vec<String> = lost.iter().map(|(key, _)| format!("'{key}'")).collect();
            let lost = lost.join(", ");
            if index.unique {
                return Err(format!(
                    "The unique index '{}' has {lost} in its key, and SQL Server cannot index the \
                     new type. Drop the index, or declare a dtype it can index.",
                    index.name
                ));
            }
            if index.keys.is_empty() {
                change.warnings.push(format!(
                    "Dropped the index '{}' on {table}: SQL Server cannot index the new type of \
                     {lost}.",
                    index.name
                ));
                continue;
            }
            change.warnings.push(format!(
                "Left {lost} out of the index '{}' on {table}: SQL Server cannot index the new type.",
                index.name
            ));
        }
        change.create.push(index.create_query(table));
    }
    Ok(change)
}

impl SqlConnector {
    /// The statements that drop the indices of the columns `alters` changes and create them
    /// again. Constraints (a primary key) are left alone: SQL Server's refusal names them.
    pub(super) async fn mssql_index_change(
        &self,
        sp: &SqlPipe,
        alters: &[ExplicitColumnAlter],
    ) -> Result<IndexChange, String> {
        let columns: IndexMap<String, String> = alters
            .iter()
            .map(|alter| (alter.column.clone(), alter.target_sql_type.clone()))
            .collect();
        let table = self.pipe_table_name(sp);
        let schema = self.get_pipe_schema(sp);
        let literal = |name: &str| name.replace('\'', "''");
        // `NOLOCK`: an in-place sync has a transaction open, whose own staged tables would
        // otherwise block this read for good.
        let rows = self
            .driver()
            .read_frame(&format!(
                "SELECT i.name AS [index], CAST(i.is_unique AS INT) AS [unique], \
                 CAST(i.type AS INT) AS [type], i.filter_definition AS [filter], \
                 c.name AS [column], CAST(ic.key_ordinal AS INT) AS [key], \
                 CAST(ic.is_descending_key AS INT) AS [descending], \
                 CAST(ic.is_included_column AS INT) AS [included], \
                 CAST(ic.partition_ordinal AS INT) AS [partition], \
                 RTRIM(ds.type) AS [space_type], ds.name AS [space], \
                 (SELECT MAX(p.data_compression_desc) FROM sys.partitions p WITH (NOLOCK) \
                 WHERE p.object_id = i.object_id AND p.index_id = i.index_id) AS [compression]\n\
                 FROM sys.schemas s WITH (NOLOCK)\n\
                 JOIN sys.tables t WITH (NOLOCK) ON t.schema_id = s.schema_id\n\
                 JOIN sys.indexes i WITH (NOLOCK) ON i.object_id = t.object_id\n\
                 JOIN sys.index_columns ic WITH (NOLOCK) \
                 ON ic.object_id = i.object_id AND ic.index_id = i.index_id\n\
                 JOIN sys.columns c WITH (NOLOCK) \
                 ON c.object_id = ic.object_id AND c.column_id = ic.column_id\n\
                 JOIN sys.data_spaces ds WITH (NOLOCK) ON ds.data_space_id = i.data_space_id\n\
                 WHERE s.name = N'{}' AND t.name = N'{}' AND i.type IN (1, 2)\n\
                 AND i.is_primary_key = 0 AND i.is_unique_constraint = 0\n\
                 ORDER BY i.index_id, ic.key_ordinal, ic.index_column_id",
                literal(
                    schema
                        .as_deref()
                        .filter(|name| !name.is_empty())
                        .unwrap_or("dbo")
                ),
                literal(&sp.target),
            ))
            .await
            .map_err(|e| e.to_string())?;
        let mut indices: Vec<Index> = Vec::new();
        for row in frame_docs(&rows) {
            let text = |key: &str| kv_str(row.get(key)).filter(|value| !value.is_empty());
            let number = |key: &str| kv_int(row.get(key)).unwrap_or_default();
            let (Some(name), Some(column)) = (text("index"), text("column")) else {
                continue;
            };
            if indices.last().is_none_or(|index| index.name != name) {
                indices.push(Index {
                    name,
                    unique: number("unique") != 0,
                    clustered: number("type") == 1,
                    filter: text("filter"),
                    compression: text("compression").filter(|kind| kind != "NONE"),
                    ..Default::default()
                });
            }
            let Some(index) = indices.last_mut() else {
                continue;
            };
            if number("partition") == 1
                && text("space_type").as_deref() == Some("PS")
                && let Some(scheme) = text("space")
            {
                index.partitions = Some((scheme, column.clone()));
            }
            if number("key") > 0 {
                index.keys.push((column, number("descending") != 0));
            } else if number("included") != 0 {
                index.included.push(column);
            }
        }
        statements(&table, indices, &columns)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn retyped(columns: &[(&str, &str)]) -> IndexMap<String, String> {
        columns
            .iter()
            .map(|(name, dtype)| (name.to_string(), dtype.to_string()))
            .collect()
    }

    #[test]
    fn a_column_that_cannot_be_a_key_leaves_the_indices_but_never_a_unique_one() {
        let index = |name: &str, unique: bool, keys: &[&str]| Index {
            name: name.into(),
            unique,
            keys: keys.iter().map(|key| (key.to_string(), false)).collect(),
            ..Default::default()
        };
        let mut covering = index("IX_covering", false, &["ts"]);
        covering.included = vec!["v".into()];
        let mut clustered = index("IX_ts", false, &["ts", "V"]);
        clustered.clustered = true;
        let indices = vec![index("IX_v", false, &["v"]), covering, clustered];
        let text = retyped(&[("v", "NVARCHAR(MAX)")]);

        let change = statements("[t]", indices.clone(), &text).unwrap();
        assert_eq!(change.drop.len(), 3);
        assert_eq!(
            change.create,
            [
                "CREATE CLUSTERED INDEX [IX_ts] ON [t] ([ts])",
                "CREATE INDEX [IX_covering] ON [t] ([ts]) INCLUDE ([v])",
            ]
        );
        assert_eq!(change.warnings.len(), 2, "{:?}", change.warnings);
        assert!(change.warnings[0].starts_with("Left 'V' out of the index 'IX_ts'"));
        assert!(change.warnings[1].starts_with("Dropped the index 'IX_v'"));

        // A type that can be a key keeps every index.
        let change = statements("[t]", indices, &retyped(&[("v", "FLOAT")])).unwrap();
        assert_eq!((change.create.len(), change.warnings.len()), (3, 0));

        let unique = vec![index("IX_u", true, &["id", "v"])];
        let refusal = statements("[t]", unique, &text).unwrap_err();
        assert!(refusal.contains("unique index 'IX_u'"), "{refusal}");
        assert!(refusal.contains("'v'"), "{refusal}");
    }

    #[test]
    fn only_the_indices_of_a_changed_column_are_rebuilt_and_the_clustered_one_first() {
        let key = |name: &str| (name.to_string(), false);
        let indices = vec![
            Index {
                name: "IX_other".into(),
                keys: vec![key("other")],
                ..Default::default()
            },
            Index {
                name: "IX_v".into(),
                unique: true,
                keys: vec![("v".into(), true), key("id")],
                included: vec!["note]s".into()],
                filter: Some("([v] IS NOT NULL)".into()),
                ..Default::default()
            },
            Index {
                name: "IX_ts".into(),
                clustered: true,
                keys: vec![key("ts"), key("V")],
                partitions: Some(("scheme".into(), "ts".into())),
                compression: Some("PAGE".into()),
                ..Default::default()
            },
        ];
        let change = statements("[dbo].[t]", indices, &retyped(&[("v", "FLOAT")])).unwrap();
        assert!(change.warnings.is_empty());
        assert_eq!(
            change.drop,
            [
                "DROP INDEX [IX_v] ON [dbo].[t]",
                "DROP INDEX [IX_ts] ON [dbo].[t]"
            ]
        );
        assert_eq!(
            change.create,
            [
                "CREATE CLUSTERED INDEX [IX_ts] ON [dbo].[t] ([ts], [V]) \
                 WITH (DATA_COMPRESSION = PAGE) ON [scheme]([ts])",
                "CREATE UNIQUE INDEX [IX_v] ON [dbo].[t] ([v] DESC, [id]) \
                 INCLUDE ([note]]s]) WHERE ([v] IS NOT NULL)",
            ]
        );
    }
}
