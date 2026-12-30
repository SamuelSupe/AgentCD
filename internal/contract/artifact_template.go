package contract

import (
	"encoding/json"
	"sync"

	v "agentcd/api/v1alpha1"
	"github.com/google/jsonschema-go/jsonschema"
)

func podTemplateSchema() schema {
	s := of[v.ArtifactPodTemplate]()
	p := s["properties"].(schema)
	s["minProperties"] = 1
	p["env"] = schema{"type": "object", "minProperties": 1, "maxProperties": 32,
		"additionalProperties": schema{"type": "string", "maxLength": 4096}}
	p["terminationGracePeriodSeconds"] = schema{"type": "integer", "minimum": 1, "maximum": 3600}
	qty := schema{"type": "string", "minLength": 1, "maxLength": 64}
	bucket := schema{"type": "object", "minProperties": 1, "additionalProperties": false, "properties": schema{"cpu": qty, "memory": qty}}
	p["resources"] = schema{"type": "object", "minProperties": 1, "additionalProperties": false, "properties": schema{"requests": bucket, "limits": bucket}}
	remove := p["remove"].(schema)
	remove["minProperties"] = 1
	r := remove["properties"].(schema)
	r["env"] = schema{"type": "array", "uniqueItems": true, "minItems": 1, "maxItems": 32,
		"items": schema{"type": "string", "maxLength": 128, "pattern": "^[A-Za-z_][A-Za-z0-9_]*$"}}
	for _, key := range []string{"requests", "limits"} {
		r[key] = schema{"type": "array", "uniqueItems": true, "minItems": 1, "maxItems": 2,
			"items": schema{"type": "string", "enum": []string{"cpu", "memory"}}}
	}
	for _, key := range []string{"startupProbe", "livenessProbe", "readinessProbe", "terminationGracePeriodSeconds"} {
		r[key] = schema{"type": "boolean", "const": true}
	}
	for _, key := range []string{"startupProbe", "livenessProbe", "readinessProbe"} {
		probe := p[key].(schema)["properties"].(schema)
		probe["path"] = schema{"type": "string", "maxLength": 256, "pattern": "^/[A-Za-z0-9_./-]*$"}
		probe["port"] = schema{"type": "integer", "minimum": 1, "maximum": 65535}
		for _, timing := range []string{"timeoutSeconds", "periodSeconds", "initialDelaySeconds", "failureThreshold"} {
			probe[timing] = schema{"type": "integer", "minimum": Pick(timing == "initialDelaySeconds", 0, 1), "maximum": 86400}
		}
	}
	return s
}

var podTemplateValidator = sync.OnceValues(func() (*jsonschema.Resolved, error) {
	data, err := json.Marshal(podTemplateSchema())
	if err != nil {
		return nil, err
	}
	var sch jsonschema.Schema
	if err := json.Unmarshal(data, &sch); err != nil {
		return nil, err
	}
	return sch.Resolve(nil)
})

// DecodePodTemplate rejects nulls before JSON decoding can turn them into
// empty strings or omissions. Only remove authorizes an explicit deletion.
func DecodePodTemplate(raw []byte, out **v.ArtifactPodTemplate) error {
	check, err := podTemplateValidator()
	if err != nil {
		return err
	}
	var value any
	if json.Unmarshal(raw, &value) != nil || check.Validate(value) != nil || Strict(raw, out) != nil {
		return v.Err(400, "INVALID_ARGUMENT", "invalid podTemplate JSON. Use the bounded fields and explicit remove lists")
	}
	return nil
}
