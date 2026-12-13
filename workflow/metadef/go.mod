module github.com/coenddt/go-store/workflow/metadef

go 1.26.0

toolchain go1.27.4

require (
	github.com/coenddt/go-store v0.0.0
	github.com/coenddt/go-store/metadef v0.0.0
	github.com/coenddt/go-store/workflow v0.0.0
	github.com/coenddt/store-gateway-go v0.0.0
)

require (
	github.com/coenddt/go-store/cachestatus v0.0.0 // indirect
	github.com/coenddt/go-store/degraded v0.0.0 // indirect
	github.com/coenddt/store-api-go v0.0.0 // indirect
	github.com/coenddt/store-graphql/go v0.0.0 // indirect
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/ebitengine/purego v0.11.3 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/graphql-go/graphql v0.8.1 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/ncruces/go-strftime v1.1.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	golang.org/x/sys v0.50.0 // indirect
	modernc.org/libc v1.82.0 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.13.0 // indirect
	modernc.org/sqlite v1.62.0 // indirect
)

replace github.com/coenddt/go-store => ../../

replace github.com/coenddt/go-store/metadef => ../../metadef

replace github.com/coenddt/go-store/cachestatus => ../../cachestatus

replace github.com/coenddt/go-store/degraded => ../../degraded

replace github.com/coenddt/go-store/workflow => ../

replace github.com/coenddt/store-gateway-go => ../../../store-gateway/go

replace github.com/coenddt/store-api-go => ../../../store-api/go

replace github.com/coenddt/store-graphql/go => ../../../store-graphql/go
