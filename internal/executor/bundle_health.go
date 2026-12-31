package executor

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
)

// Some controllers only publish observedGeneration on individual conditions.
func currentBundleCondition(o *obj, path string) bool {
	idx := strings.LastIndex(path, "].")
	if idx < 0 || o.GetGeneration() == 0 {
		return true
	}
	selector := path[:idx]
	raw, found, err := evalReadPath(o.Object, selector+"].observedGeneration", true)
	generation, valid := raw.(int64)
	return err == nil && (!found || valid && generation >= o.GetGeneration())
}

// A status assertion can add to, but never bypass, native readiness.
func bundleObjectReady(o *obj, checks []v.CRCondition) (bool, error) {
	_, ok, err := crReadinessOK(o, "", nil)
	if err != nil || !ok {
		return false, err
	}
	kind := o.GetAPIVersion() + "/" + o.GetKind()
	if kind == "batch/v1/Job" && readCRPath(o, ".status.conditions[type=Failed].status") == "True" {
		return false, v.Err(409, "JOB_FAILED", "bundle Job %s/%s failed", o.GetNamespace(), o.GetName())
	}
	for _, check := range checks {
		value, found, err := evalReadPath(o.Object, check.Path, true)
		if err != nil || !found || value == nil || !currentBundleCondition(o, check.Path) {
			return false, err
		}
		switch value.(type) {
		case bool, string, int64, float64:
			if fmt.Sprint(value) != check.Equals {
				return false, nil
			}
		default:
			return false, v.Err(422, "INVALID_RESOURCE", "bundle health check %s must select a scalar field on %s/%s", check.Path, o.GetNamespace(), o.GetName())
		}
	}
	switch kind {
	case "apps/v1/Deployment":
		return depReady(o), nil
	case "apps/v1/StatefulSet":
		return stsStableReady(o), nil
	case "apps/v1/DaemonSet":
		return daemonStableReady(o), nil
	case "v1/Pod":
		return podReady(o), nil
	case "v1/PersistentVolumeClaim":
		return textAt(o, "status", "phase") == "Bound", nil
	case "v1/Namespace":
		return textAt(o, "status", "phase") == "Active", nil
	case "v1/Service":
		return textAt(o, "spec", "type") != "LoadBalancer" || len(sliceAt(o, "status", "loadBalancer", "ingress")) > 0, nil
	case "batch/v1/Job":
		return readCRPath(o, ".status.conditions[type=Complete].status") == "True", nil
	case "apiextensions.k8s.io/v1/CustomResourceDefinition":
		const est, names, term = ".status.conditions[type=Established].status", ".status.conditions[type=NamesAccepted].status", ".status.conditions[type=Terminating].status"
		return readCRPath(o, est) == "True" && currentBundleCondition(o, est) &&
			readCRPath(o, names) == "True" && currentBundleCondition(o, names) &&
			readCRPath(o, term) != "True", nil
	case "gateway.networking.k8s.io/v1/Gateway":
		const path = ".status.conditions[type=Programmed].status"
		return readCRPath(o, path) == "True" && currentBundleCondition(o, path), nil
	case "gateway.networking.k8s.io/v1/HTTPRoute", "gateway.networking.k8s.io/v1/GRPCRoute":
		return bundleRouteReady(o), nil
	case "external-secrets.io/v1/ExternalSecret", "external-secrets.io/v1beta1/ExternalSecret",
		"external-secrets.io/v1/SecretStore", "external-secrets.io/v1beta1/SecretStore",
		"external-secrets.io/v1/ClusterSecretStore", "external-secrets.io/v1beta1/ClusterSecretStore":
		const path = ".status.conditions[type=Ready].status"
		return readCRPath(o, path) == "True" && currentBundleCondition(o, path), nil
	}
	// Static objects such as ConfigMaps have no controller-owned status.
	const path = ".status.conditions[type=Ready].status"
	if state := readCRPath(o, path); state != nil {
		return state == "True" && currentBundleCondition(o, path), nil
	}
	return true, nil
}

func bundleRouteReady(o *obj) bool {
	refs := sliceAt(o, "spec", "parentRefs")
	parents := sliceAt(o, "status", "parents")
	if len(refs) == 0 || len(parents) == 0 {
		return false
	}
	gen := o.GetGeneration()
	condOK := func(conditions any, kind string) bool {
		return slices.ContainsFunc(c.As[[]any](conditions), func(item any) bool {
			m := c.As[M](item)
			if m["type"] != kind || m["status"] != "True" {
				return false
			}
			if gen == 0 {
				return true
			}
			if obs, ok := m["observedGeneration"]; ok {
				g, valid := obs.(int64)
				return valid && g >= gen
			}
			return true
		})
	}
	normGroup := func(m M) string {
		if raw, exists := m["group"]; exists && raw != nil {
			return c.As[string](raw)
		}
		return gatewayGroup
	}
	normKind := func(m M) string {
		return cmp.Or(at[string](m, "kind"), "Gateway")
	}
	for _, rawRef := range refs {
		ref := c.As[M](rawRef)
		refNS := cmp.Or(at[string](ref, "namespace"), o.GetNamespace())
		refGroup, refKind := normGroup(ref), normKind(ref)
		refSection, refPort := at[string](ref, "sectionName"), valueInt(ref["port"])
		matched := slices.ContainsFunc(parents, func(rawParent any) bool {
			st := c.As[M](rawParent)
			p := at[M](st, "parentRef")
			pNS := cmp.Or(at[string](p, "namespace"), o.GetNamespace())
			if p["name"] != ref["name"] || pNS != refNS || normGroup(p) != refGroup || normKind(p) != refKind {
				return false
			}
			if at[string](p, "sectionName") != refSection || valueInt(p["port"]) != refPort {
				return false
			}
			return condOK(st["conditions"], "Accepted") && condOK(st["conditions"], "ResolvedRefs")
		})
		if !matched {
			return false
		}
	}
	return true
}

func bundleHealthChecks(bundle v.ManifestBundle) map[bundleKey][]v.CRCondition {
	checks := map[bundleKey][]v.CRCondition{}
	for _, h := range bundle.HealthChecks {
		checks[bundleKey{h.GVK, h.Namespace, h.Name}] = h.Conditions
	}
	return checks
}

// Allocated fields and controller defaults may change after the write. A
// dry-run must converge on the same live object without changing any data.
func (k *Kubernetes) verifyBundleWrite(ctx context.Context, manifest, live *obj, fm, digest string) error {
	desired := manifest.DeepCopy()
	desired.SetUID(live.GetUID())
	desired.SetResourceVersion("")
	observed, err := k.ssaPatchObject(ctx, desired, fm, true, token(live))
	if err != nil {
		return err
	}
	if uid(observed) != uid(live) || bundleObjectDigest(observed) != digest {
		return drift(res(live.GetKind(), live.GetName()), "object changed after the original bundle write")
	}
	return nil
}

func (k *Kubernetes) waitBundleReady(ctx context.Context, bundle v.ManifestBundle, ordered []*obj, summary *v.BundleSummary) error {
	checks := bundleHealthChecks(bundle)
	for {
		var readyCount int
		var pending string
		for i, manifest := range ordered {
			item := summary.Diffs[i] // Applied diffs precede any prunes, in manifest order.
			o, err := k.getBundleObject(ctx, schemaFromGVK(item.GVK), item.Namespace, item.Name)
			if err != nil {
				return err
			}
			if o == nil || del(o) || item.UID == "" || uid(o) != item.UID {
				return drift(res(item.GVK.Kind, item.Name), "object removed or replaced during bundle verification")
			}
			if !unowned(o, bundle.Target.App) {
				return v.Err(409, v.CodeOwnershipConflict, "%s %s/%s ownership changed during bundle verification", item.GVK, item.Namespace, item.Name)
			}
			if digest := bundleReviewedDigest(o, item.AfterDigest); digest != item.AfterDigest {
				if err := k.verifyBundleWrite(ctx, manifest, o, bundleFieldManager(bundle), digest); err != nil {
					return err
				}
			}
			if !bundle.WaitReady {
				continue
			}
			ready, err := bundleObjectReady(o, checks[bundleKey{item.GVK, item.Namespace, item.Name}])
			if err != nil {
				return err
			}
			if ready {
				readyCount++
			} else if pending == "" {
				pending = fmt.Sprintf("%s %s/%s", item.GVK, item.Namespace, item.Name)
			}
		}
		summary.Ready, summary.Pending = readyCount, pending
		if summary.Pending == "" {
			return nil
		}
		if !until(ctx, cmp.Or(k.PollInterval, 500*time.Millisecond)) {
			return ctx.Err()
		}
	}
}
