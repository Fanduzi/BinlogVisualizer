package mysqlexpr

import "strings"

// MariaDB represents JSON as text and provides the JSON functions directly.
// Keep the expression and columns passed to the local evaluator intact.
func mariaDBDiffCase(c diffCase) diffCase {
	c.expr = strings.ReplaceAll(c.expr, "utf8mb4_tr_0900_ai_ci", "utf8mb4_turkish_ci")
	if doc, path, ok := strings.Cut(c.expr, " ->> "); ok {
		c.expr = "JSON_UNQUOTE(JSON_EXTRACT(" + doc + ", " + path + "))"
	} else if doc, path, ok := strings.Cut(c.expr, " -> "); ok {
		c.expr = "JSON_EXTRACT(" + doc + ", " + path + ")"
	}
	c.cols = append([]diffCol(nil), c.cols...)
	for i, col := range c.cols {
		if col.val.kind == genJSON {
			c.cols[i].sql = "JSON_EXTRACT(" + strings.TrimSuffix(strings.TrimPrefix(col.sql, "CAST("), " AS JSON)") + ", '$')"
		}
	}
	return c
}
