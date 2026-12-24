module github.com/ShellMonster/anansi-spider/benchmarks

go 1.27.3

require (
	github.com/PuerkitoBio/goquery v1.14.0
	github.com/ShellMonster/anansi-spider v0.0.0
	github.com/ShellMonster/anansi-spider/ext/selector v0.0.0
	github.com/ShellMonster/anansi-spider/ext/tls v0.0.0
	github.com/andybalholm/brotli v1.3.0
	github.com/goccy/go-json v0.10.5
	github.com/gocolly/colly/v2 v2.3.0
	github.com/klauspost/compress v1.20.4
)

require (
	github.com/andybalholm/cascadia v1.3.5 // indirect
	github.com/antchfx/htmlquery v1.4.0 // indirect
	github.com/antchfx/xmlquery v1.5.0 // indirect
	github.com/antchfx/xpath v1.4.0 // indirect
	github.com/bdandy/go-errors v1.2.2 // indirect
	github.com/bdandy/go-socks4 v1.2.3 // indirect
	github.com/bits-and-blooms/bitset v1.24.4 // indirect
	github.com/bogdanfinn/fhttp v0.7.3 // indirect
	github.com/bogdanfinn/quic-go-utls v1.0.13-utls // indirect
	github.com/bogdanfinn/tls-client v1.18.1 // indirect
	github.com/bogdanfinn/utls v1.8.2-barnius // indirect
	github.com/bogdanfinn/websocket v1.5.9-barnius // indirect
	github.com/gobwas/glob v0.2.3 // indirect
	github.com/golang/groupcache v0.0.0-20241129210726-2c02b8208cf8 // indirect
	github.com/golang/protobuf v1.5.4 // indirect
	github.com/kennygrant/sanitize v1.2.4 // indirect
	github.com/molecule-man/go-brrr v1.2.0 // indirect
	github.com/nlnwa/whatwg-url v0.6.2 // indirect
	github.com/quic-go/qpack v0.6.0 // indirect
	github.com/saintfish/chardet v0.0.0-20230101081208-5e3ef4b5456d // indirect
	github.com/tam7t/hpkp v0.0.0-20160821193359-2b70b4024ed5 // indirect
	github.com/temoto/robotstxt v1.1.2 // indirect
	github.com/tidwall/gjson v1.22.1 // indirect
	github.com/tidwall/match v1.2.2 // indirect
	github.com/tidwall/pretty v1.3.2 // indirect
	golang.org/x/crypto v0.61.0 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	google.golang.org/appengine v1.6.8 // indirect
	google.golang.org/protobuf v1.36.10 // indirect
)

replace (
	github.com/ShellMonster/anansi-spider => ..
	github.com/ShellMonster/anansi-spider/ext/selector => ../ext/selector
	github.com/ShellMonster/anansi-spider/ext/tls => ../ext/tls
)
