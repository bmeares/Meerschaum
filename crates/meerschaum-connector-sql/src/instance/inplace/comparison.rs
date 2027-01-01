//! SQL for the delta, its join to the backtrack, and the unseen and updated rows.

use super::matching::{Columns, MatchSql, RowMatch};
use crate::ident::sql_item_name;
use crate::queries::update::{get_null_replacement, null_replacement_applies, null_safe_equals};
use indexmap::IndexMap;

pub(super) struct Comparison<'a> {
    pub(super) rows: RowMatch<'a>,
    pub(super) names: &'a IndexMap<&'static str, String>,
    pub(super) aliases: &'a IndexMap<&'static str, String>,
    pub(super) alias_as: &'a str,
}

impl Comparison<'_> {
    pub(super) fn delta(
        &self,
        new_cols: &Columns,
        backtrack_def: Option<&str>,
        pipe_name: &str,
        observe_changes: bool,
    ) -> Option<String> {
        let names = self.names;
        let alias_as = self.alias_as;
        let a_new = &self.aliases["new"];
        let a_bt = &self.aliases["backtrack"];
        let upsert = self.rows.upsert;
        let backtrack_cols_types = self.rows.backtrack;
        let q = |c: &str| sql_item_name(c, self.rows.staged.flavor, None);
        let common_cols: Vec<String> = new_cols
            .keys()
            .filter(|c| backtrack_cols_types.contains_key(*c))
            .cloned()
            .collect();
        let MatchSql {
            projection: null_replace_new_cols_str,
            indexed_match,
            matching_columns,
        } = self.rows.expressions(new_cols, &common_cols, a_new, a_bt);
        if !upsert {
            let unmatched = common_cols
                .iter()
                .map(|c| format!("{a_bt}.{} IS NULL", q(c)))
                .collect::<Vec<_>>()
                .join("\n    AND\n    ");
            Some(format!(
                "SELECT{null_replace_new_cols_str}\nFROM {}{alias_as} {a_new}\nLEFT OUTER JOIN {}{alias_as} {a_bt}\n    ON\n    {matching_columns}\nWHERE\n    {unmatched}",
                names["new"], names["backtrack"],
            ))
        } else if observe_changes {
            // Constant time bounds exclude compressed history before the anti-join.
            // Nullable conflict keys retain the unrestricted comparison.
            let comparison_target = if let Some(bt) = backtrack_def {
                format!("({bt})")
            } else {
                pipe_name.to_string()
            };
            Some(format!(
                "SELECT{null_replace_new_cols_str}\nFROM {}{alias_as} {a_new}\nWHERE NOT EXISTS (\n    SELECT 1 FROM {comparison_target}{alias_as} {a_bt}\n    WHERE {indexed_match}{matching_columns}\n)",
                names["update"],
            ))
        } else {
            None
        }
    }

    pub(super) fn joined(&self, delta_cols: &Columns) -> String {
        let names = self.names;
        let alias_as = self.alias_as;
        let a_delta = &self.aliases["delta"];
        let a_bt = &self.aliases["backtrack"];
        let flavor = self.rows.staged.flavor;
        let new_cols_types = self.rows.staged.converted;
        let backtrack_cols_types = self.rows.backtrack;
        let on_cols = self.rows.on_cols;
        let q = |c: &str| sql_item_name(c, flavor, None);
        let get_col_typ = |col: &str, types: &Columns| self.rows.staged.column_type(col, types);
        format!(
            "SELECT\n    {},\n    {}\nFROM {}{alias_as} {a_delta}\nLEFT OUTER JOIN {}{alias_as} {a_bt}\n    ON\n    {}",
            delta_cols
                .keys()
                .map(|c| format!("{a_delta}.{} AS {}", q(c), q(&format!("{c}_delta"))))
                .collect::<Vec<_>>()
                .join(",\n    "),
            backtrack_cols_types
                .keys()
                .map(|c| format!("{a_bt}.{} AS {}", q(c), q(&format!("{c}_backtrack"))))
                .collect::<Vec<_>>()
                .join(",\n    "),
            names["delta"],
            names["backtrack"],
            on_cols
                .keys()
                .map(|c| {
                    let typ = get_col_typ(c, new_cols_types);
                    if !null_replacement_applies(&typ, Some(flavor)) {
                        return format!(
                            "    {}",
                            null_safe_equals(
                                &format!("{a_delta}.{}", q(c)),
                                &format!("{a_bt}.{}", q(c)),
                                &typ,
                                &get_col_typ(c, backtrack_cols_types),
                                Some(flavor),
                            )
                        );
                    }
                    format!(
                        "    COALESCE({a_delta}.{}, {})\n        =\n        COALESCE({a_bt}.{}, {})",
                        q(c),
                        get_null_replacement(&typ, Some(flavor)),
                        q(c),
                        get_null_replacement(&typ, Some(flavor)),
                    )
                })
                .collect::<Vec<_>>()
                .join("\n    AND\n    "),
        )
    }

    pub(super) fn unseen_and_update(
        &self,
        delta_cols: &Columns,
        delta_cols_types: &Columns,
    ) -> (String, String) {
        let names = self.names;
        let alias_as = self.alias_as;
        let a_joined = &self.aliases["joined"];
        let flavor = self.rows.staged.flavor;
        let q = |c: &str| sql_item_name(c, flavor, None);
        let get_col_typ = |col: &str, types: &Columns| self.rows.staged.column_type(col, types);
        let case_cols = delta_cols
            .keys()
            .map(|c| {
                let typ = get_col_typ(c, delta_cols_types);
                if !null_replacement_applies(&typ, Some(flavor)) {
                    // Its NULLs were kept (no stand-in to turn back into NULL).
                    return format!("{} AS {}", q(&format!("{c}_delta")), q(c));
                }
                format!(
                    "CASE\n        WHEN {} != {} THEN {}\n        ELSE NULL\n    END AS {}",
                    q(&format!("{c}_delta")),
                    get_null_replacement(&typ, Some(flavor)),
                    q(&format!("{c}_delta")),
                    q(c)
                )
            })
            .collect::<Vec<_>>()
            .join(",\n    ");
        let select_unseen_query = format!(
            "SELECT\n    {case_cols}\nFROM {}{alias_as} {a_joined}\nWHERE\n    {}",
            names["joined"],
            delta_cols
                .keys()
                .map(|c| format!("{} IS NULL", q(&format!("{c}_backtrack"))))
                .collect::<Vec<_>>()
                .join("\n    AND\n    "),
        );
        let select_update_query = format!(
            "SELECT\n    {case_cols}\nFROM {}{alias_as} {a_joined}\nWHERE\n    {}",
            names["joined"],
            delta_cols
                .keys()
                .map(|c| format!("{} IS NOT NULL", q(&format!("{c}_backtrack"))))
                .collect::<Vec<_>>()
                .join("\n    OR\n    "),
        );
        (select_unseen_query, select_update_query)
    }
}
