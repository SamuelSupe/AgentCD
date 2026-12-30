package v1alpha1

const (
	HorizontalPodAutoscaler = "HorizontalPodAutoscaler"
	ScaledObject            = "ScaledObject"
	RetargetAutoscaler      = "retargetAutoscaler"
)

// Autoscaling identifies an existing namespaced scaler. AgentCD manages
// its Deployment target, leaving scaling policy and triggers untouched.
type Autoscaling struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

func (a Autoscaling) Resource() Resource { return Resource{Kind: a.Kind, Name: a.Name} }

func (a Autoscaling) Retarget(deployment string) Action {
	return Action{Type: RetargetAutoscaler, Name: a.Name, ResourceKind: a.Kind, ScaleTarget: deployment}
}
