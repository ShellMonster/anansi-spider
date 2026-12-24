package selector

import (
	"strings"

	"golang.org/x/net/html"
)

const (
	maxMarkdownTableCols = 64
	maxMarkdownTableRows = 2048
)

func (r *mdRenderer) renderTable(table *html.Node, w *mdWriter, depth, quoteDepth int) {
	if r.inTable {
		r.renderFlatTable(table, w, depth, quoteDepth)
		return
	}
	budget := w.remaining()
	if budget <= 0 {
		w.truncated = true
		return
	}

	var rows [][]string
	maxCols := 0
	tableTruncated := false

	var collectRows func(parent *html.Node, d int)
	collectRows = func(parent *html.Node, d int) {
		if d >= maxMarkdownDOMDepth || len(rows) >= maxMarkdownTableRows || w.truncated || budget <= 0 {
			return
		}
		for c := parent.FirstChild; c != nil && len(rows) < maxMarkdownTableRows; c = c.NextSibling {
			if c.Type != html.ElementNode || c.Namespace != "" || r.shouldSkip(c) {
				continue
			}
			if budget <= 0 {
				tableTruncated = true
				return
			}
			switch c.Data {
			case "tr":
				isFirstRow := len(rows) == 0
				cells, rowTrunc := r.extractTableRow(c, d+1, quoteDepth, isFirstRow, &budget)
				if rowTrunc {
					tableTruncated = true
				}
				if len(cells) > 0 {
					if isFirstRow {
						budget -= 2 + 6*len(cells) // "\n|" + " --- |" * cols
					} else if len(cells) < maxCols {
						budget -= 3 * (maxCols - len(cells)) // trailing empty "  |" cells
					}
					maxCols = max(maxCols, len(cells))
					rows = append(rows, cells)
				}
			case "thead", "tbody", "tfoot":
				collectRows(c, d+1)
			}
		}
	}
	collectRows(table, depth)

	if len(rows) == 0 || maxCols == 0 {
		if tableTruncated {
			w.truncated = true
		}
		return
	}

	w.ensureNewlines(2)
	w.flushPending()
	for i, row := range rows {
		if w.truncated {
			break
		}
		if i > 0 {
			w.writeRaw("\n")
		}
		w.writeRaw(formatTableRow(row, maxCols))
		if i == 0 {
			w.writeRaw("\n")
			w.writeRaw(formatTableSeparator(maxCols))
		}
	}
	if tableTruncated {
		w.truncated = true
	}
	w.ensureNewlines(2)
}

func (r *mdRenderer) renderFlatTable(parent *html.Node, w *mdWriter, depth, quoteDepth int) {
	if depth >= maxMarkdownDOMDepth || w.truncated {
		return
	}
	for c := parent.FirstChild; c != nil && !w.truncated; c = c.NextSibling {
		if c.Type != html.ElementNode || c.Namespace != "" || r.shouldSkip(c) {
			continue
		}
		switch c.Data {
		case "thead", "tbody", "tfoot", "tr":
			r.renderFlatTable(c, w, depth+1, quoteDepth)
			w.markSpace()
		case "td", "th":
			w.markSpace()
			r.renderChildren(c, w, depth+1, 0, quoteDepth, false)
			w.markSpace()
		default:
			r.renderNode(c, w, depth+1, 0, quoteDepth, false)
		}
	}
}

func (r *mdRenderer) extractTableRow(tr *html.Node, depth, quoteDepth int, isFirstRow bool, budget *int) ([]string, bool) {
	var cells []string
	truncated := false
	for c := tr.FirstChild; c != nil && len(cells) < maxMarkdownTableCols; c = c.NextSibling {
		if c.Type != html.ElementNode || c.Namespace != "" || (c.Data != "td" && c.Data != "th") || r.shouldSkip(c) {
			continue
		}
		if *budget <= 0 {
			truncated = true
			break
		}
		if len(cells) == 0 {
			if isFirstRow {
				*budget -= 1 // leading "|"
			} else {
				*budget -= 2 // "\n|"
			}
			if *budget <= 0 {
				truncated = true
				break
			}
		}
		sub := newMDWriter(*budget, 64)
		prevInTable := r.inTable
		r.inTable = true
		r.renderChildren(c, &sub, depth, 0, quoteDepth, false)
		r.inTable = prevInTable
		if sub.truncated {
			truncated = true
		}
		cell := escapeTableCell(collapseSingleLine(sub.finish()))
		cells = append(cells, cell)
		*budget -= len(cell) + 3 // " " + cell + " |"
	}
	return cells, truncated
}

func formatTableRow(cells []string, numCols int) string {
	var b strings.Builder
	b.WriteByte('|')
	for i := range numCols {
		b.WriteByte(' ')
		if i < len(cells) {
			b.WriteString(cells[i])
		}
		b.WriteString(" |")
	}
	return b.String()
}

func formatTableSeparator(numCols int) string {
	var b strings.Builder
	b.WriteByte('|')
	for range numCols {
		b.WriteString(" --- |")
	}
	return b.String()
}

func escapeTableCell(s string) string {
	if !strings.ContainsRune(s, '|') {
		return s
	}
	return strings.ReplaceAll(s, "|", `\|`)
}
