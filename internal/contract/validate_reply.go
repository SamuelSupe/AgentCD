package contract

import (
	"encoding/json"
	"errors"
	"sync"

	"github.com/google/jsonschema-go/jsonschema"
)

// Compile the same success branch published in OpenAPI once per operation.
// Validate a separate decoding, never re-encode the original integer epochs.
var replySchemas sync.Map

func (op Operation) ValidateReply(raw json.RawMessage, args Args, mutationID string) error {
	compile, _ := replySchemas.LoadOrStore(op.Name, sync.OnceValues(func() (*jsonschema.Resolved, error) {
		data, err := json.Marshal(op.successSchema())
		if err != nil {
			return nil, err
		}
		var s jsonschema.Schema
		if err = json.Unmarshal(data, &s); err != nil {
			return nil, err
		}
		return s.Resolve(nil)
	}))
	shape, err := compile.(func() (*jsonschema.Resolved, error))()
	if err != nil {
		return err
	}
	var value map[string]any
	if err = json.Unmarshal(raw, &value); err != nil {
		return err
	}
	if err := shape.Validate(value); err != nil {
		return err
	}
	// Shape alone cannot distinguish a collection from the requested receipt,
	// or an actionable preview from the result of a mutation.
	expectedID := mutationID
	if op.Name == "request_get" {
		expectedID = args.RequestID
	}
	if expectedID != "" && value["requestId"] != expectedID ||
		op.Name == "request_get" && expectedID == "" && value["items"] == nil ||
		op.Preview(args) && value["allowed"] == nil {
		return errors.New("reply does not identify the requested operation")
	}
	if args.RunID != "" && (mutationID != "" || op.Name == "run_context" || op.Name == "run_watch") && value["runId"] != args.RunID {
		return errors.New("reply identifies another run")
	}
	return nil
}
