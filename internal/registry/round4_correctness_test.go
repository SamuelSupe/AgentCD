package registry

import "testing"

func TestRound4BundleMediaAndYAMLDocEnd(t *testing.T) {
	// Non-tar media types containing "tar" must NOT be classified as raw tar.
	if got := classifyLayerMedia("application/vnd.target.manifests.v1+yaml", []byte("apiVersion: v1\n")); got != "yaml" {
		t.Fatalf("expected yaml for vendor target mediaType, got %q", got)
	}
	if got := classifyLayerMedia("application/vnd.oci.image.layer.v1.tar+zstd", nil); got != "unsupported" {
		t.Fatalf("expected unsupported for tar+zstd, got %q", got)
	}
	for _, mt := range []string{"application/x-tar", "application/tar", "application/vnd.oci.image.layer.v1.tar", "application/vnd.example+tar"} {
		if got := classifyLayerMedia(mt, nil); got != "tar" {
			t.Fatalf("expected tar for %q, got %q", mt, got)
		}
	}

	// Trailing non-comment content after YAML document end marker `...` must fail closed.
	badStream := []byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n... {\"apiVersion\":\"v1\",\"kind\":\"ConfigMap\",\"metadata\":{\"name\":\"b\"}}\n")
	if _, err := parseBundleStreams([][]byte{badStream}); err == nil {
		t.Fatal("expected error for inline content after YAML document end marker")
	}

	// `...` followed only by whitespace/comment must still be accepted cleanly.
	goodStream := []byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n  namespace: shop\n... # end doc\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: b\n  namespace: shop\n")
	objs, err := parseBundleStreams([][]byte{goodStream})
	if err != nil || len(objs) != 2 {
		t.Fatalf("expected 2 valid docs separated by `... # comment`, got len=%d err=%v", len(objs), err)
	}
}
