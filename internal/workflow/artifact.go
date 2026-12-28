package workflow

import (
	"regexp"
	"strconv"
	"strings"

	v "agentcd/api/v1alpha1"
	"k8s.io/apimachinery/pkg/util/validation"
)

const MaxVersions = 1024

var repositoryPath = regexp.MustCompile(`^[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*(?:/[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*)*$`)
var sha256Digest = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)

func SHA256Digest(s string) bool { return sha256Digest.MatchString(s) }

func Repository(s string) bool {
	host, name, ok := strings.Cut(s, "/")
	if !ok || len(s) > 255 || !repositoryPath.MatchString(name) {
		return false
	}
	hostname, port, hasPort := strings.Cut(host, ":")
	if len(validation.IsDNS1123Subdomain(hostname)) != 0 || !hasPort && !strings.Contains(hostname, ".") && hostname != "localhost" {
		return false
	}
	if hasPort {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 || strconv.FormatUint(n, 10) != port {
			return false
		}
	}
	return true
}
func configured(app v.Application) bool {
	if len(app.Versions) > 0 {
		return app.Versions[0].ConfigMap != ""
	}
	return app.ArtifactSource != nil && app.ArtifactSource.ConfigMap != ""
}

func TagFilter(pattern string) (*regexp.Regexp, error) {
	if len(pattern) == 0 || len(pattern) > 256 {
		return nil, Invalid("tagPattern must have 1..256 bytes")
	}
	re, err := regexp.Compile("^(?:" + pattern + ")$")
	if err != nil {
		return nil, Invalid("invalid artifact tagPattern")
	}
	return re, nil
}
func ValidateSource(app v.Application, s *v.ArtifactSource) error {
	if !Repository(s.Repository) || s.Replicas < app.MinReady || s.Replicas > app.Risk.MaxReplicas {
		return Invalid("artifactSource requires an explicit registry/repository and replicas within application limits")
	}
	if _, err := TagFilter(s.TagPattern); err != nil {
		return err
	}
	if configured(app) != (s.ConfigMap != "") || len(s.Config) > 0 && s.ConfigMap == "" || s.ConfigMap != "" && !strings.Contains(s.ConfigMap, "{version}") {
		return Invalid("artifactSource must use the same configuration mode and a unique {version} ConfigMap")
	}
	if s.ConfigMap != "" {
		if err := Action(v.Action{Type: "config", Name: strings.ReplaceAll(s.ConfigMap, "{version}", "v1"), Data: s.Config}); err != nil {
			return err
		}
	}
	return nil
}

// The same validated filter is used for all pins in a catalog or sync batch.
type ArtifactTemplate struct {
	source *v.ArtifactSource
	filter *regexp.Regexp
}

func Template(s *v.ArtifactSource) (ArtifactTemplate, error) {
	if s == nil {
		return ArtifactTemplate{}, v.Err(409, "NO_ARTIFACT_SOURCE", "configure artifactSource on the application")
	}
	re, err := TagFilter(s.TagPattern)
	return ArtifactTemplate{source: s, filter: re}, err
}

// Expand accepts no deployment fields from a registry or a CI client.
func (t ArtifactTemplate) Expand(version, digest string) (v.Artifact, error) {
	var art v.Artifact
	s := t.source
	if s == nil || t.filter == nil || !Version(version) || !t.filter.MatchString(version) || !SHA256Digest(digest) {
		return art, v.Err(422, "ARTIFACT_REJECTED", "version must match tagPattern and have a SHA-256 digest")
	}
	expand := func(raw string) string { return strings.ReplaceAll(raw, "{version}", version) }
	art = v.Artifact{Version: version, Image: s.Repository + "@" + digest, Replicas: s.Replicas, ConfigMap: expand(s.ConfigMap)}
	if s.Config != nil {
		art.Config = make(map[string]string, len(s.Config))
		for key, value := range s.Config {
			art.Config[key] = expand(value)
		}
	}
	if art.ConfigMap != "" {
		if err := Action(v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config}); err != nil {
			return art, err
		}
	}
	return art, nil
}
