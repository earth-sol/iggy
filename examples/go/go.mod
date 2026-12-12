module github.com/apache/iggy/examples/go

go 1.25

replace github.com/apache/iggy/foreign/go => ../../foreign/go

require github.com/apache/iggy/foreign/go v0.0.0-00010101000000-000000000000

require (
	github.com/google/uuid v1.6.0 // indirect
	github.com/klauspost/compress v1.20.2 // indirect
)
