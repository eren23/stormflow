use std::fmt::Write;

/// Print rows as an aligned ASCII table to stdout.
/// `headers` are column names, `rows` are vectors of cell strings.
pub fn print_table(headers: &[&str], rows: &[Vec<String>]) {
    let output = format_table(headers, rows);
    print!("{output}");
}

/// Format rows as an aligned ASCII table string.
pub fn format_table(headers: &[&str], rows: &[Vec<String>]) -> String {
    if headers.is_empty() {
        return String::new();
    }

    // Compute column widths: max of header and all row values.
    let mut widths: Vec<usize> = headers.iter().map(|h| h.len()).collect();
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            if i < widths.len() {
                widths[i] = widths[i].max(cell.len());
            }
        }
    }

    let mut out = String::new();

    // Header row
    for (i, header) in headers.iter().enumerate() {
        if i > 0 {
            out.push_str("  ");
        }
        let _ = write!(out, "{:<width$}", header, width = widths[i]);
    }
    out.push('\n');

    // Separator
    for (i, w) in widths.iter().enumerate() {
        if i > 0 {
            out.push_str("  ");
        }
        for _ in 0..*w {
            out.push('-');
        }
    }
    out.push('\n');

    // Data rows
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            if i > 0 {
                out.push_str("  ");
            }
            if i < widths.len() {
                let _ = write!(out, "{:<width$}", cell, width = widths[i]);
            }
        }
        out.push('\n');
    }

    out
}

/// Format a job status string with ANSI colors.
/// - "running" -> green
/// - "failed" -> red
/// - "completed" -> yellow
/// - others -> no color
pub fn format_status(status: &str) -> String {
    match status {
        "running" => format!("\x1b[32m{status}\x1b[0m"),
        "failed" => format!("\x1b[31m{status}\x1b[0m"),
        "completed" => format!("\x1b[33m{status}\x1b[0m"),
        "pending" => format!("\x1b[36m{status}\x1b[0m"),
        "cancelled" => format!("\x1b[90m{status}\x1b[0m"),
        _ => status.to_string(),
    }
}

/// Render a DAG as ASCII art.
///
/// Each node is displayed with its id and name, edges are drawn as arrows.
///
/// Example output:
/// ```text
/// [0] source_input (source)
///  └──> [1] filter_1 (operator)
///        └──> [2] sink_output (sink)
/// ```
pub fn format_dag(
    nodes: &[(usize, String, String)], // (id, name, kind)
    edges: &[(usize, usize)],          // (from, to)
) -> String {
    if nodes.is_empty() {
        return String::from("(empty DAG)\n");
    }

    let mut out = String::new();

    // Build adjacency: from -> [to, ...]
    let mut children: std::collections::HashMap<usize, Vec<usize>> =
        std::collections::HashMap::new();
    let mut has_parent = std::collections::HashSet::new();
    for &(from, to) in edges {
        children.entry(from).or_default().push(to);
        has_parent.insert(to);
    }

    // Find roots (nodes with no incoming edges)
    let roots: Vec<usize> = nodes
        .iter()
        .filter(|(id, _, _)| !has_parent.contains(id))
        .map(|(id, _, _)| *id)
        .collect();

    // Node lookup
    let node_map: std::collections::HashMap<usize, (&str, &str)> = nodes
        .iter()
        .map(|(id, name, kind)| (*id, (name.as_str(), kind.as_str())))
        .collect();

    fn render_node(
        node_id: usize,
        prefix: &str,
        is_last: bool,
        node_map: &std::collections::HashMap<usize, (&str, &str)>,
        children: &std::collections::HashMap<usize, Vec<usize>>,
        out: &mut String,
    ) {
        let (name, kind) = node_map.get(&node_id).copied().unwrap_or(("?", "?"));
        let connector = if prefix.is_empty() {
            ""
        } else if is_last {
            "└──> "
        } else {
            "├──> "
        };
        let _ = writeln!(out, "{prefix}{connector}[{node_id}] {name} ({kind})");

        let child_prefix = if prefix.is_empty() {
            " ".to_string()
        } else if is_last {
            format!("{prefix}     ")
        } else {
            format!("{prefix}│    ")
        };

        if let Some(kids) = children.get(&node_id) {
            for (i, &kid) in kids.iter().enumerate() {
                let last = i == kids.len() - 1;
                render_node(kid, &child_prefix, last, node_map, children, out);
            }
        }
    }

    for (i, &root) in roots.iter().enumerate() {
        if i > 0 {
            out.push('\n');
        }
        render_node(root, "", false, &node_map, &children, &mut out);
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_table_empty_headers() {
        let result = format_table(&[], &[]);
        assert_eq!(result, "");
    }

    #[test]
    fn test_format_table_headers_only() {
        let result = format_table(&["ID", "NAME"], &[]);
        assert!(result.contains("ID"));
        assert!(result.contains("NAME"));
        assert!(result.contains("--"));
        // Should have header + separator = 2 lines
        assert_eq!(result.lines().count(), 2);
    }

    #[test]
    fn test_format_table_alignment() {
        let rows = vec![
            vec!["1".into(), "short".into()],
            vec!["200".into(), "a longer value".into()],
        ];
        let result = format_table(&["ID", "VALUE"], &rows);
        let lines: Vec<&str> = result.lines().collect();
        // All lines should have the same visual structure
        assert_eq!(lines.len(), 4); // header + sep + 2 data rows
        // The separator should be at least as wide as headers
        assert!(lines[1].contains("--"));
    }

    #[test]
    fn test_format_table_content() {
        let rows = vec![vec!["abc".into(), "def".into()]];
        let result = format_table(&["COL1", "COL2"], &rows);
        assert!(result.contains("abc"));
        assert!(result.contains("def"));
        assert!(result.contains("COL1"));
        assert!(result.contains("COL2"));
    }

    #[test]
    fn test_format_table_column_width_driven_by_data() {
        let rows = vec![vec!["very_long_value".into()]];
        let result = format_table(&["X"], &rows);
        let lines: Vec<&str> = result.lines().collect();
        // Separator should be as wide as the longest value
        assert!(lines[1].len() >= "very_long_value".len());
    }

    #[test]
    fn test_format_status_running() {
        let s = format_status("running");
        assert!(s.contains("\x1b[32m")); // green
        assert!(s.contains("running"));
        assert!(s.contains("\x1b[0m")); // reset
    }

    #[test]
    fn test_format_status_failed() {
        let s = format_status("failed");
        assert!(s.contains("\x1b[31m")); // red
        assert!(s.contains("failed"));
    }

    #[test]
    fn test_format_status_completed() {
        let s = format_status("completed");
        assert!(s.contains("\x1b[33m")); // yellow
        assert!(s.contains("completed"));
    }

    #[test]
    fn test_format_status_unknown() {
        let s = format_status("something_else");
        assert_eq!(s, "something_else");
        assert!(!s.contains("\x1b["));
    }

    #[test]
    fn test_format_dag_empty() {
        let result = format_dag(&[], &[]);
        assert!(result.contains("empty DAG"));
    }

    #[test]
    fn test_format_dag_linear() {
        let nodes = vec![
            (0, "source_input".into(), "source".into()),
            (1, "filter_1".into(), "operator".into()),
            (2, "sink_output".into(), "sink".into()),
        ];
        let edges = vec![(0, 1), (1, 2)];
        let result = format_dag(&nodes, &edges);
        assert!(result.contains("[0] source_input (source)"));
        assert!(result.contains("[1] filter_1 (operator)"));
        assert!(result.contains("[2] sink_output (sink)"));
        assert!(result.contains("└──>") || result.contains("├──>"));
    }

    #[test]
    fn test_format_dag_single_node() {
        let nodes = vec![(0, "lonely".into(), "source".into())];
        let result = format_dag(&nodes, &[]);
        assert!(result.contains("[0] lonely (source)"));
    }

    #[test]
    fn test_format_dag_fan_out() {
        let nodes = vec![
            (0, "src".into(), "source".into()),
            (1, "op1".into(), "operator".into()),
            (2, "op2".into(), "operator".into()),
        ];
        let edges = vec![(0, 1), (0, 2)];
        let result = format_dag(&nodes, &edges);
        assert!(result.contains("[0] src"));
        assert!(result.contains("[1] op1"));
        assert!(result.contains("[2] op2"));
    }
}
