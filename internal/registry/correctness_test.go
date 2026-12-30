package registry

import (
	"archive/tar"
	"bytes"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestEgressTransportDisablesProxy(t *testing.T) {
	cl, err := newClient(Source{
		Target:     v.Target{Namespace: "shop", App: "orders"},
		Repository: "registry.example.org/team/orders",
		Interval:   5,
	})
	if err != nil {
		t.Fatal(err)
	}
	if cl.egressTransport.Proxy != nil {
		t.Fatal("egressTransport inherited http.ProxyFromEnvironment instead of clearing Proxy=nil")
	}
}

func TestParseNextLinkRFC8288(t *testing.T) {
	cases := []struct {
		name    string
		headers []string
		want    string
		wantOK  bool
	}{
		{
			name:    "ignores-prev-only",
			headers: []string{`</v2/repo/tags/list?last=v1>; rel="prev"`},
			want:    "",
			wantOK:  false,
		},
		{
			name:    "picks-next-after-prev",
			headers: []string{`</v2/repo/tags/list?last=v1>; rel="prev", </v2/repo/tags/list?last=v2>; rel="next"`},
			want:    "/v2/repo/tags/list?last=v2",
			wantOK:  true,
		},
		{
			name:    "multi-header-and-multi-rel",
			headers: []string{`</v2/repo/tags/list?last=v1>; rel="prev"`, `</v2/repo/tags/list?last=v3>; title="a;b"; rel="up next"`},
			want:    "/v2/repo/tags/list?last=v3",
			wantOK:  true,
		},
		{
			name:    "unquoted-rel-next",
			headers: []string{`</v2/repo/tags/list?n=100&last=v5>; rel=next`},
			want:    "/v2/repo/tags/list?n=100&last=v5",
			wantOK:  true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok, err := parseNextLink(tc.headers)
			if err != nil {
				t.Fatalf("parseNextLink(%v) unexpected err: %v", tc.headers, err)
			}
			if ok != tc.wantOK || got != tc.want {
				t.Fatalf("parseNextLink(%v) = (%q, %v), want (%q, %v)", tc.headers, got, ok, tc.want, tc.wantOK)
			}
		})
	}
}

func TestParseBearerChallengeToken68AndMalformedSkip(t *testing.T) {
	headers := []string{
		`Negotiate YII= , Basic realm="ignored", Bearer realm="https://auth.example.org/token",service="reg.example.org",scope="repository:team/app:pull"`,
	}
	realm, svc, scope, ok := parseBearerChallenge(headers)
	if !ok || realm != "https://auth.example.org/token" || svc != "reg.example.org" || scope != "repository:team/app:pull" {
		t.Fatalf("got (%q,%q,%q,%v)", realm, svc, scope, ok)
	}

	// Malformed non-Bearer challenge followed by valid Bearer challenge.
	headers2 := []string{
		`Custom brokenparam, Bearer realm="https://auth.example.org/tok2", service="reg2"`,
	}
	realm2, svc2, _, ok2 := parseBearerChallenge(headers2)
	if !ok2 || realm2 != "https://auth.example.org/tok2" || svc2 != "reg2" {
		t.Fatalf("got (%q,%q,%v)", realm2, svc2, ok2)
	}
}

func TestClassifyLayerMediaSniffsUncompressedTar(t *testing.T) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	body := []byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cm\n")
	if err := tw.WriteHeader(&tar.Header{Name: "cm.yaml", Mode: 0644, Size: int64(len(body))}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(body); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if got := classifyLayerMedia("application/octet-stream", buf.Bytes()); got != "tar" {
		t.Fatalf("classifyLayerMedia(octet-stream, tar) = %q, want tar", got)
	}
	if got := classifyLayerMedia("", buf.Bytes()); got != "tar" {
		t.Fatalf("classifyLayerMedia(empty, tar) = %q, want tar", got)
	}
}
