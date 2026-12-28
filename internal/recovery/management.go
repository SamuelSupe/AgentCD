package recovery

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"agentcd/internal/leadership"
	"agentcd/internal/store"
	coordination "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

type management struct {
	client             kubernetes.Interface
	db                 store.Store
	cluster, namespace string
}

func Open(cfg *rest.Config, cluster, namespace string) (*management, error) {
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	db, err := store.NewKube(cfg, namespace)
	if err != nil {
		return nil, err
	}
	return &management{client: client, db: db, cluster: cluster, namespace: namespace}, nil
}

func (m *management) offline(ctx context.Context) (string, *coordination.Lease, error) {
	core := m.client.CoreV1()
	system, err := core.Namespaces().Get(ctx, "kube-system", metav1.GetOptions{})
	if err != nil {
		return "", nil, err
	}
	deployment, err := m.client.AppsV1().Deployments(m.namespace).Get(ctx, "agentcd", metav1.GetOptions{})
	if err != nil {
		return "", nil, err
	}
	if deployment.Spec.Replicas == nil || *deployment.Spec.Replicas != 0 || deployment.Status.Replicas != 0 {
		return "", nil, errors.New("scale deployment/agentcd to zero and wait for shutdown")
	}
	containers := deployment.Spec.Template.Spec.Containers
	if !slices.ContainsFunc(containers, func(c corev1.Container) bool {
		return c.Name == "agentcd" && slices.Contains(c.Args, "-cluster-id="+m.cluster)
	}) {
		return "", nil, errors.New("cluster ID does not match deployment/agentcd")
	}
	pods, err := core.Pods(m.namespace).List(ctx, metav1.ListOptions{LabelSelector: "app.kubernetes.io/name=agentcd", Limit: 1})
	if err != nil {
		return "", nil, err
	}
	if len(pods.Items) > 0 {
		return "", nil, errors.New("controller Pods still exist")
	}
	lease, err := m.client.CoordinationV1().Leases(m.namespace).Get(ctx, leadership.Name, metav1.GetOptions{})
	if err != nil {
		return "", nil, err
	}
	if id := lease.Spec.HolderIdentity; id != nil && *id != "" && !strings.HasPrefix(*id, leadership.Maintenance) {
		renewal, seconds := lease.Spec.RenewTime, lease.Spec.LeaseDurationSeconds
		if renewal == nil || seconds == nil || time.Now().Before(renewal.Add(time.Duration(*seconds)*time.Second)) {
			return "", nil, errors.New("leader lease is still active")
		}
	}
	return string(system.UID), lease, nil
}

func (m *management) Backup(ctx context.Context, path string) (Summary, error) {
	uid, lease, err := m.offline(ctx)
	if err != nil {
		return Summary{}, err
	}
	if id := lease.Spec.HolderIdentity; id != nil && strings.HasPrefix(*id, leadership.Maintenance) {
		return Summary{}, errors.New("finish the pending restore before backing up")
	}
	s, err := capture(ctx, m.db, m.cluster, uid, m.namespace)
	if err != nil {
		return Summary{}, err
	}
	uid2, after, err := m.offline(ctx)
	if err != nil {
		return Summary{}, err
	}
	if uid != uid2 || lease.UID != after.UID || lease.ResourceVersion != after.ResourceVersion {
		return Summary{}, errors.New("cluster or controller lease changed during backup")
	}
	if err = s.save(path); err != nil {
		return Summary{}, err
	}
	return s.Summary(), nil
}

// Restore never deletes a record or overwrites a nonempty status. Holding the
// election lock through verification prevents a partial restore from becoming
// runnable even if an operator accidentally scales the Deployment back up.
func (m *management) Restore(ctx context.Context, s *Snapshot) error {
	if err := s.verify(); err != nil {
		return err
	}
	uid, lease, err := m.offline(ctx)
	if err != nil {
		return err
	}
	if m.cluster != s.Cluster || m.namespace != s.Namespace || uid != s.ClusterUID {
		return errors.New("backup belongs to a different cluster or namespace")
	}
	marker := leadership.Maintenance + s.SHA256
	resume := false
	if id := lease.Spec.HolderIdentity; id != nil && strings.HasPrefix(*id, leadership.Maintenance) {
		if *id != marker {
			return errors.New("another snapshot owns the incomplete restore")
		}
		resume = true
	}
	plan, err := s.compare(ctx, m.db, resume)
	if err != nil {
		return err
	}
	leases := m.client.CoordinationV1().Leases(m.namespace)
	lease.Spec.HolderIdentity = &marker
	held, err := leases.Update(ctx, lease, metav1.UpdateOptions{})
	if err != nil {
		return err
	}
	if err = s.restore(ctx, m.db, plan); err != nil {
		return fmt.Errorf("restore locked, retry this same snapshot: %w", err)
	}
	uid, after, err := m.offline(ctx)
	if err != nil {
		return err
	}
	if uid != s.ClusterUID || held.UID != after.UID || held.ResourceVersion != after.ResourceVersion {
		return errors.New("cluster or lease changed during restore, verify before resuming")
	}
	after.Spec.HolderIdentity = nil
	if after.Annotations == nil {
		after.Annotations = map[string]string{}
	}
	after.Annotations[leadership.RestoredAt] = time.Now().UTC().Format(time.RFC3339Nano)
	after.Annotations["agentcd.io/restored-sha256"] = s.SHA256
	_, err = leases.Update(ctx, after, metav1.UpdateOptions{})
	return err
}
