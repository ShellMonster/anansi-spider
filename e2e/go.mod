module github.com/ShellMonster/anansi-spider/e2e

go 1.27.3

require (
	github.com/ShellMonster/anansi-spider v0.0.0
	github.com/ShellMonster/anansi-spider/ext/js v0.0.0
	github.com/ShellMonster/anansi-spider/ext/mongo v0.0.0
	github.com/ShellMonster/anansi-spider/ext/redis v0.0.0
	github.com/ShellMonster/anansi-spider/ext/rod v0.0.0
	github.com/ShellMonster/anansi-spider/ext/selector v0.0.0-00010101000000-000000000000
	github.com/ShellMonster/anansi-spider/ext/sql v0.0.0
	github.com/ShellMonster/anansi-spider/ext/tls v0.0.0
	github.com/go-sql-driver/mysql v1.11.0
	github.com/jackc/pgx/v5 v5.13.0
	github.com/klauspost/compress v1.20.4
	github.com/redis/go-redis/v9 v9.24.1
	go.mongodb.org/mongo-driver/v2 v2.11.0
	golang.org/x/text v0.45.0
)

require (
	filippo.io/edwards25519 v1.2.0 // indirect
	github.com/PuerkitoBio/goquery v1.14.0 // indirect
	github.com/andybalholm/brotli v1.3.0 // indirect
	github.com/andybalholm/cascadia v1.3.5 // indirect
	github.com/antchfx/htmlquery v1.4.0 // indirect
	github.com/antchfx/xpath v1.4.0 // indirect
	github.com/bdandy/go-errors v1.2.2 // indirect
	github.com/bdandy/go-socks4 v1.2.3 // indirect
	github.com/bogdanfinn/fhttp v0.7.3 // indirect
	github.com/bogdanfinn/quic-go-utls v1.0.13-utls // indirect
	github.com/bogdanfinn/tls-client v1.18.1 // indirect
	github.com/bogdanfinn/utls v1.8.2-barnius // indirect
	github.com/bogdanfinn/websocket v1.5.9-barnius // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/dlclark/regexp2/v2 v2.13.2 // indirect
	github.com/go-rod/rod v0.116.2 // indirect
	github.com/go-sourcemap/sourcemap v2.1.4+incompatible // indirect
	github.com/golang/groupcache v0.0.0-20210331224755-41bb18bfe9da // indirect
	github.com/google/pprof v0.0.0-20230207041349-798e818bf904 // indirect
	github.com/grafana/sobek v0.0.0-20261214135830-32fe722227d3 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	github.com/molecule-man/go-brrr v1.2.0 // indirect
	github.com/quic-go/qpack v0.6.0 // indirect
	github.com/tam7t/hpkp v0.0.0-20160821193359-2b70b4024ed5 // indirect
	github.com/tidwall/gjson v1.22.1 // indirect
	github.com/tidwall/match v1.2.2 // indirect
	github.com/tidwall/pretty v1.3.2 // indirect
	github.com/xdg-go/scram v1.4.0 // indirect
	github.com/xdg-go/stringprep v1.0.4 // indirect
	github.com/youmark/pkcs8 v0.0.0-20240726163527-a2c0da244d78 // indirect
	github.com/ysmood/fetchup v0.2.3 // indirect
	github.com/ysmood/goob v0.4.0 // indirect
	github.com/ysmood/got v0.40.0 // indirect
	github.com/ysmood/gson v0.7.3 // indirect
	github.com/ysmood/leakless v0.9.0 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	golang.org/x/crypto v0.61.0 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
)

replace (
	github.com/ShellMonster/anansi-spider => ..
	github.com/ShellMonster/anansi-spider/ext/js => ../ext/js
	github.com/ShellMonster/anansi-spider/ext/mongo => ../ext/mongo
	github.com/ShellMonster/anansi-spider/ext/redis => ../ext/redis
	github.com/ShellMonster/anansi-spider/ext/rod => ../ext/rod
	github.com/ShellMonster/anansi-spider/ext/selector => ../ext/selector
	github.com/ShellMonster/anansi-spider/ext/sql => ../ext/sql
	github.com/ShellMonster/anansi-spider/ext/tls => ../ext/tls
)
