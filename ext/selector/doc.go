// Package selector provides multi-charset HTML/XML/JSON/Regex extraction and
// WHATWG-compliant link resolution for Anansi Spider responses. It wraps
// goquery (CSS), htmlquery (XPath), gjson (JSON), and compiled regexes with
// bounded caches and automatic CJK/Western encoding detection.
package selector
