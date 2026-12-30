package workflow

import (
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestArtifactPodTemplateBoundaries(t *testing.T) {
	app := v.Application{Port: 8080, Approval: v.ApprovalPolicy{Mode: "independent"},
		Rebaseline: &v.RebaselinePolicy{VersionEnv: "VERSION"}}
	for name, p := range map[string]v.ArtifactPodTemplate{
		"empty":             {},
		"version variable":  {Env: map[string]string{"VERSION": "other"}},
		"credential name":   {Env: map[string]string{"API_TOKEN": "private"}},
		"credential value":  {Env: map[string]string{"ENDPOINT": "https://name:pwd@host"}},
		"expanded value":    {Env: map[string]string{"REGION": "$(API_TOKEN)"}},
		"non-public path":   {StartupProbe: &v.HTTPStartupProbe{Path: "/live?key=value", Port: 8080}},
		"undeclared port":   {ReadinessProbe: &v.HTTPStartupProbe{Path: "/ready", Port: 9090}},
		"negative interval": {LivenessProbe: &v.HTTPStartupProbe{Path: "/health", Port: 8080, PeriodSeconds: -1}},
		"excess grace":      {TerminationGracePeriodSeconds: 3601},
		"negative quantity": {Resources: &v.TemplateResources{Requests: map[string]string{"cpu": "-1"}}},
		"arbitrary device":  {Resources: &v.TemplateResources{Limits: map[string]string{"device.local/gpu": "1"}}},
		"overcommit":        {Resources: &v.TemplateResources{Requests: map[string]string{"memory": "2Gi"}, Limits: map[string]string{"memory": "1Gi"}}},
		"set and delete":    {Env: map[string]string{"FLAG": "1"}, Remove: &v.TemplateRemoval{Env: []string{"FLAG"}}},
		"remove pin":        {Remove: &v.TemplateRemoval{Env: []string{"VERSION"}}},
		"remove sensitive":  {Remove: &v.TemplateRemoval{Env: []string{"API_TOKEN"}}},
		"duplicate":         {Remove: &v.TemplateRemoval{Env: []string{"REGION", "REGION"}}},
		"empty removal":     {Remove: &v.TemplateRemoval{}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := ValidateArtifactPodTemplate(app, &p); err == nil {
				t.Fatal("accepted an unsupported template")
			}
		})
	}
	before := &v.TemplateBinding{PodTemplate: &v.ArtifactPodTemplate{
		Env: map[string]string{"LEVEL": "info", "REGION": "west"}, Resources: &v.TemplateResources{Limits: map[string]string{"cpu": "1"}},
	}}
	after, err := ArtifactTemplateBinding(app, before, &v.ArtifactPodTemplate{
		Env: map[string]string{"LEVEL": "debug"}, Resources: &v.TemplateResources{Requests: map[string]string{"cpu": "50m"}},
	})
	if err != nil || after.PodTemplate.Env["REGION"] != "west" || after.PodTemplate.Env["LEVEL"] != "debug" ||
		after.PodTemplate.Resources.Limits["cpu"] != "1" || before.PodTemplate.Env["LEVEL"] != "info" {
		t.Fatalf("overlay did not preserve settings and the old version: %+v %v", after, err)
	}
	app.Approval.Mode = "autonomous"
	if _, err := ArtifactTemplateBinding(app, after, nil); err == nil {
		t.Fatal("inherited an approved template without fresh review")
	}
	app.Workload = &v.WorkloadSpec{Kind: v.WorkloadStatefulSet}
	if err := ValidateArtifactPodTemplate(app, after.PodTemplate); err == nil {
		t.Fatal("accepted a Deployment overlay for a StatefulSet")
	}
}

func TestArtifactPodTemplateRemovalInheritsAndCanBeReintroduced(t *testing.T) {
	app := v.Application{Port: 8080, Approval: v.ApprovalPolicy{Mode: "independent"}}
	before := &v.TemplateBinding{PodTemplate: &v.ArtifactPodTemplate{
		Env: map[string]string{"LEVEL": "debug", "REGION": "east"}, ReadinessProbe: &v.HTTPStartupProbe{Path: "/ready", Port: 8080},
		Resources:                     &v.TemplateResources{Requests: map[string]string{"cpu": "10m"}, Limits: map[string]string{"cpu": "1"}},
		TerminationGracePeriodSeconds: 10,
	}}
	initial := v.Digest(before)
	for _, remove := range []*v.TemplateRemoval{
		{Env: []string{"UNTRACKED"}}, {LivenessProbe: true}, {Requests: []string{"cpu"}}, {Limits: []string{"memory"}},
	} {
		if _, err := ArtifactTemplateBinding(app, before, &v.ArtifactPodTemplate{Remove: remove}); err == nil {
			t.Fatalf("accepted an unsafe removal: %+v", remove)
		}
	}
	remove := &v.TemplateRemoval{Env: []string{"LEVEL"}, Requests: []string{"cpu"}, Limits: []string{"cpu"}, ReadinessProbe: true, TerminationGracePeriodSeconds: true}
	change := &v.ArtifactPodTemplate{Remove: remove}
	if _, err := ArtifactTemplateBinding(app, nil, change); err == nil {
		t.Fatal("unreviewed baseline removal accepted")
	}
	next, err := ArtifactTemplateBinding(app, before, change)
	if err != nil || !v.JSONEqual(next.PodTemplate, &v.ArtifactPodTemplate{Env: map[string]string{"REGION": "east"}, Remove: remove}) || v.Digest(before) != initial {
		t.Fatalf("removal mutated earlier version or retained old settings: %+v %v", next, err)
	}
	reused, err := ArtifactTemplateBinding(app, next, &v.ArtifactPodTemplate{Env: map[string]string{"REGION": "west"}})
	if err != nil || !v.JSONEqual(reused.PodTemplate.Remove, remove) {
		t.Fatal("stale fields would reappear on the other slot", reused, err)
	}
	restored, err := ArtifactTemplateBinding(app, reused, before.PodTemplate)
	if err != nil || !v.JSONEqual(restored.PodTemplate, before.PodTemplate) || v.Digest(before) != initial {
		t.Fatal("explicit new values must supersede removal intent", restored, err)
	}
}
