package executor

import (
	"context"
	"errors"

	v "agentcd/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func configProofDigest(o *obj) string {
	return v.Digest([]any{objectDigest(o), o.Object["data"], o.Object["binaryData"], o.Object["immutable"]})
}

// A reference in a scaled-to-zero template is still a reference. This also
// covers init/ephemeral containers, env, envFrom and projected volumes.
func collectConfigRefs(value any, names map[string]bool) {
	switch x := value.(type) {
	case []any:
		for _, part := range x {
			collectConfigRefs(part, names)
		}
	case map[string]any:
		for k, part := range x {
			switch k {
			case "configMap", "configMapKeyRef", "configMapRef":
				if ref, ok := part.(M); ok {
					if name, ok := ref["name"].(string); ok && name != "" {
						names[name] = true
					}
				}
			}
			collectConfigRefs(part, names)
		}
	}
}

// No deletion is permitted on a partial list or a failed permission check.
func (k *Kubernetes) ConfigUsers(ctx context.Context, t v.Target) (map[string]bool, error) {
	names := map[string]bool{}
	for _, gvr := range []schema.GroupVersionResource{
		resources["Pod"], resources["Deployment"], resources["ReplicaSet"], resources["Job"],
		{Version: "v1", Resource: "replicationcontrollers"}, {Version: "v1", Resource: "podtemplates"},
		{Group: "apps", Version: "v1", Resource: "daemonsets"}, {Group: "apps", Version: "v1", Resource: "statefulsets"},
		{Group: "batch", Version: "v1", Resource: "cronjobs"},
	} {
		opts := metav1.ListOptions{Limit: 128}
		for {
			batch, err := k.Client.Resource(gvr).Namespace(t.Namespace).List(ctx, opts)
			if err != nil {
				return nil, err
			}
			for i := range batch.Items {
				obj := batch.Items[i].Object
				collectConfigRefs(obj["spec"], names)
				collectConfigRefs(obj["template"], names)
			}
			if batch.GetContinue() == "" {
				break
			}
			if batch.GetContinue() == opts.Continue {
				return nil, errors.New("incomplete workload reference inventory")
			}
			opts.Continue = batch.GetContinue()
		}
	}
	return names, nil
}

// RetireBinding is called for a verified tombstone or an eligible versioned
// config. Never transfer ownership or remove an object by name alone.
func (k *Kubernetes) RetireBinding(ctx context.Context, b v.Binding, state v.BindingState) (bool, error) {
	res := b.Resource
	if _, ok := resources[res.Kind]; !ok {
		return false, nil
	}
	o, err := k.get(ctx, b.Target, res)
	if apierrors.IsNotFound(err) {
		return state.RetiredUID != "" || state.Config != nil && !state.Config.CleanupAfter.IsZero(), nil
	}
	if err != nil {
		return false, err
	}
	proof := state.Config
	if res.Kind != "ConfigMap" || state.UID == "" || state.UID != string(o.GetUID()) || o.GetResourceVersion() == "" ||
		proof == nil || proof.CleanupAfter.IsZero() || proof.RunID == "" || proof.Marker == "" || token(o) != proof.Marker ||
		o.Object["immutable"] != true || o.GetLabels()[appLabel] != b.Target.App || o.GetDeletionTimestamp() != nil ||
		len(o.GetFinalizers()) != 0 || len(o.GetOwnerReferences()) != 0 || configProofDigest(o) != proof.Digest {
		return false, nil
	}
	if err = k.owned(ctx, b.Target, res, o); err != nil {
		return false, err
	}
	uid, rv := o.GetUID(), o.GetResourceVersion()
	err = k.client(b.Target, res.Kind).Delete(ctx, res.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}})
	if err != nil && !apierrors.IsNotFound(err) {
		return false, err
	}
	_, err = k.get(ctx, b.Target, res)
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	return false, err
}
