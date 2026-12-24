#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Pure-Python table and CSV formatting helpers for the Dash console (no pandas import).
"""

from __future__ import annotations

import csv
import io
from typing import Any, Dict, List, Optional


def _doc_columns(docs: List[Dict[str, Any]]) -> List[str]:
    columns: List[str] = []
    seen = set()
    for doc in docs:
        if not isinstance(doc, dict):
            continue
        for key in doc:
            if key not in seen:
                seen.add(key)
                columns.append(key)
    return columns


def clamp_query_limit(limit_value: Any, default: int = 100, maximum: int = 5000) -> int:
    """Bound a console query row limit to `1..=maximum`, falling back to `default`."""
    if limit_value is None:
        return default
    try:
        return max(1, min(int(limit_value), maximum))
    except (TypeError, ValueError):
        return default


def docs_to_table(docs: List[Dict[str, Any]]) -> Any:
    """Build a Bootstrap table directly from row dicts without importing pandas."""
    import dash_bootstrap_components as dbc
    from dash import html

    columns = _doc_columns(docs)
    header = html.Thead(html.Tr([html.Th(str(col)) for col in columns]))
    body = html.Tbody([
        html.Tr([
            html.Td('' if doc.get(col) is None else str(doc.get(col)))
            for col in columns
        ])
        for doc in docs
        if isinstance(doc, dict)
    ])
    return dbc.Table([header, body], bordered=False, hover=True)


def build_recent_data_table(pipe: Any, limit: int = 10, debug: bool = False) -> Any:
    """Render the newest rows of `pipe` as a Bootstrap table without pandas."""
    from dash import html

    try:
        ### Not the backtrack window: rows further apart than it would leave out all but one.
        docs = pipe.get_data(order='desc', limit=limit, as_docs=True, debug=debug)
        if not docs:
            return html.P("No recent data.")
        return html.Div(docs_to_table(docs), style={'overflowX': 'auto'})
    except Exception as e:
        return html.P(f"Could not retrieve recent data:\n{e}")


def docs_to_csv(
    docs: List[Dict[str, Any]],
    fallback_columns: Optional[List[str]] = None,
    columns: Optional[List[str]] = None,
) -> str:
    """
    Serialize row dicts to CSV text using stdlib `csv` (no pandas import): `columns` in their
    order, else every column of the rows (`fallback_columns` without rows).
    """
    buf = io.StringIO()
    columns = list(columns or _doc_columns(docs) or fallback_columns or [])
    if columns:
        writer = csv.DictWriter(buf, fieldnames=columns, extrasaction='ignore')
        writer.writeheader()
        for doc in docs:
            if isinstance(doc, dict):
                writer.writerow({
                    k: (v.isoformat() if hasattr(v, 'isoformat') else v)
                    for k, v in doc.items()
                })
    return buf.getvalue()
