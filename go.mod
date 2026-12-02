module m31labs.dev/corkscrewdb

go 1.26.11

require (
	github.com/stretchr/testify v1.11.1
	google.golang.org/grpc v1.80.0
	google.golang.org/protobuf v1.36.11
	lukechampine.com/blake3 v1.4.1
	m31labs.dev/eos v0.2.1-0.20260629152717-af61a9313c41
	m31labs.dev/mll v0.1.0
	m31labs.dev/turboquant v0.2.1
)

replace (
	m31labs.dev/arbiter => ../arbiter
	m31labs.dev/eos => ../eos
	m31labs.dev/turboquant => ../turboquant
)

require (
	github.com/BurntSushi/toml v1.6.0 // indirect
	github.com/davecgh/go-spew v1.1.2-0.20180830191138-d8f796af33cc // indirect
	github.com/fsnotify/fsnotify v1.9.0 // indirect
	github.com/klauspost/cpuid/v2 v2.0.9 // indirect
	github.com/kr/text v0.2.0 // indirect
	github.com/odvcencio/gotreesitter v0.58.0 // indirect
	github.com/pmezard/go-difflib v1.0.1-0.20181226105442-5d4384ee4fb2 // indirect
	golang.org/x/net v0.52.0 // indirect
	golang.org/x/sys v0.43.0 // indirect
	golang.org/x/text v0.35.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260226221140-a57be14db171 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
	m31labs.dev/arbiter v0.0.0 // indirect
	m31labs.dev/prism v0.1.2 // indirect
)
