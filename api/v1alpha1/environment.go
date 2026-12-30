package v1alpha1

import "encoding/json"

// EnvironmentTemplate is embedded in an administrator-owned ReleasePolicy rule.
type EnvironmentTemplate struct {
	Name string `json:"name"`
	// Preserve omitted fields so the DeliveryApplication CRD can apply its own defaults.
	Application json.RawMessage `json:"application"`
}

// EnvironmentResource pins both the binding and the object reviewed for removal.
type EnvironmentResource struct {
	BundleGVK     GVK      `json:"bundleGVK,omitzero"`
	Namespace     string   `json:"namespace,omitempty"`
	Resource      Resource `json:"resource"`
	Operation     string   `json:"operation"`
	BindingUID    string   `json:"bindingUid"`
	BindingDigest string   `json:"bindingDigest"`
	UID           string   `json:"uid,omitempty"`
	LiveDigest    string   `json:"liveDigest,omitempty"`
}

type EnvironmentPreview struct {
	// A large set of retired bindings has no live objects to delete. Its
	// content-addressed pages are sealed only when the preview is consumed.
	RetiredHead       string                `json:"retiredHead,omitempty"`
	RetiredCount      int                   `json:"retiredCount,omitempty"`
	BundleApproval    *ApprovalPolicy       `json:"bundleApproval,omitempty"`
	Target            Target                `json:"target"`
	Action            string                `json:"environmentAction"`
	Template          string                `json:"environmentTemplate,omitempty"`
	Allowed           bool                  `json:"allowed"`
	DeclarationUID    string                `json:"declarationUid,omitempty"`
	ApplicationDigest string                `json:"applicationDigest"`
	StateDigest       string                `json:"stateDigest"`
	PolicyVersion     string                `json:"policyVersion"`
	Resources         []EnvironmentResource `json:"resources"`
	PreviewDigest     string                `json:"previewDigest"`
}
