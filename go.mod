module blades-lab

go 1.25.0

require (
	github.com/go-kratos/blades v0.5.0
	github.com/go-kratos/blades/contrib/openai v0.0.0-00010101000000-000000000000
	github.com/go-kratos/blades/contrib/session/jsonl v0.0.0-00010101000000-000000000000
	github.com/google/jsonschema-go v0.3.0
)

require (
	github.com/google/uuid v1.6.0 // indirect
	github.com/openai/openai-go/v3 v3.8.1 // indirect
	github.com/tidwall/gjson v1.19.0 // indirect
	github.com/tidwall/match v1.2.0 // indirect
	github.com/tidwall/pretty v1.2.1 // indirect
	github.com/tidwall/sjson v1.2.5 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

replace github.com/go-kratos/blades => ../blades

replace github.com/go-kratos/blades/contrib/openai => ../blades/contrib/openai

replace github.com/go-kratos/blades/contrib/session/jsonl => ../blades/contrib/session/jsonl
