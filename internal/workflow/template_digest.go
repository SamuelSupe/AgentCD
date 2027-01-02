package workflow

import (
	"path"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"k8s.io/apimachinery/pkg/api/resource"
)

const (
	maxMinReadySeconds = 600
	maxPodGraceSeconds = 3600
	maxScratchBytes    = int64(1 << 30) // 1Gi
	maxEnvValueBytes   = 4096
)

var (
	minScratchQty = resource.NewQuantity(1, resource.DecimalSI)
	maxScratchQty = resource.NewQuantity(maxScratchBytes, resource.BinarySI)

	sensitiveEnvValueRe = regexp.MustCompile(`(?i)(?:(?:^|[^a-z0-9])(?:bearer|basic)(?:\s|%20|\+)+\S|-----begin\s|eyJ[A-Za-z0-9_-]{4,}\.eyJ[A-Za-z0-9_-]{4,}|(?:token|secret|password|passwd|apikey|api_key|api-key|authorization|access_key|private_key)\s*[=:]\s*\S|[a-z][a-z0-9+.-]*://[^\s/@:]+:[^\s/@]+@|gh[pousr]_[A-Za-z0-9]{10,}|github_pat_[A-Za-z0-9_]{10,}|sk-[A-Za-z0-9_-]{10,}|sk_(?:live|test)_[A-Za-z0-9]{10,}|AKIA[0-9A-Z]{16}|ASIA[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{20,}|xox[baprs]-[A-Za-z0-9-]{10,}|glpat-[A-Za-z0-9_-]{10,}|npm_[A-Za-z0-9]{10,}|pypi-[A-Za-z0-9_-]{10,})`)

	sensitiveEnvTokens = map[string]bool{
		"SECRET": true, "SECRETS": true,
		"PASSWORD": true, "PASSWD": true, "PWD": true, "PASSPHRASE": true,
		"TOKEN": true, "TOKENS": true,
		"APIKEY": true, "PRIVATEKEY": true, "SECRETKEY": true, "ACCESSKEY": true,
		"SIGNINGKEY": true, "CLIENTSECRET": true, "AUTHKEY": true, "MASTERKEY": true,
		"SESSIONKEY": true, "CREDENTIAL": true, "CREDENTIALS": true, "CREDS": true,
		"AUTHORIZATION": true, "BEARER": true, "JWT": true, "COOKIE": true,
	}

	sensitiveEnvPairs = map[[2]string]bool{
		{"API", "KEY"}: true, {"PRIVATE", "KEY"}: true, {"SECRET", "KEY"}: true,
		{"ACCESS", "KEY"}: true, {"SIGNING", "KEY"}: true, {"AUTH", "KEY"}: true,
		{"MASTER", "KEY"}: true, {"ENCRYPTION", "KEY"}: true, {"DECRYPTION", "KEY"}: true,
		{"SESSION", "KEY"}: true, {"CLIENT", "SECRET"}: true, {"TLS", "KEY"}: true,
		{"SSL", "KEY"}: true, {"SSH", "KEY"}: true, {"RSA", "KEY"}: true,
		{"GPG", "KEY"}: true, {"OAUTH", "KEY"}: true, {"WEBHOOK", "KEY"}: true,
		{"BASIC", "AUTH"}: true, {"BEARER", "AUTH"}: true, {"AUTH", "HEADER"}: true,
	}
)

// SplitDeploymentTemplate separates a Deployment spec into an immutable core
// projection (hashed as 64-hex coreDigest) and a bounded reviewed projection
// (hashed as "sha256:<64hex>" reviewedDigest) without mutating depSpec.
//
// Fail-closed by construction: only the 5 bounded non-topological fields are
// extracted into reviewedDigest; every other field (including unknown/future
// fields, topology, security contexts, sidecars, initContainers, images, ports,
// command/args, envFrom, valueFrom envs, versionEnv, and non-scratch volumes)
// stays in coreDigest.
func SplitDeploymentTemplate(depSpec map[string]any, mainContainer, versionEnv string) (coreDigest, reviewedDigest string, hasExecStartup bool, err error) {
	if depSpec == nil || !Name(mainContainer) || (versionEnv != "" && !validEnvName(versionEnv)) {
		return "", "", false, Invalid("invalid Deployment spec, container name, or version variable")
	}
	core := deepCopyMap(depSpec)
	minReady := 0
	if rawMin, exists := core["minReadySeconds"]; exists && rawMin != nil {
		n, ok := contract.ExactInt(rawMin)
		if !ok || outRange(n, 0, maxMinReadySeconds) {
			return "", "", false, Invalid("minReadySeconds must be an integer between 0 and 600")
		}
		minReady = n
	}
	delete(core, "minReadySeconds")

	tmpl, ok := core["template"].(map[string]any)
	if !ok || tmpl == nil {
		return "", "", false, Invalid("Deployment spec is missing template")
	}
	podSpec, ok := tmpl["spec"].(map[string]any)
	if !ok || podSpec == nil {
		return "", "", false, Invalid("Deployment template is missing pod spec")
	}
	podReviewed, hasExec, err := splitPodSpec(podSpec, mainContainer, versionEnv)
	if err != nil {
		return "", "", false, err
	}
	reviewed := map[string]any{
		"minReadySeconds": minReady,
		"pod":             podReviewed,
	}
	return v.Digest(core), "sha256:" + v.Digest(reviewed), hasExec, nil
}

// ReviewedPodDigest extracts and hashes the Pod-level reviewed projection from
// a live Pod spec or Deployment template spec without mutating podSpec.
func ReviewedPodDigest(podSpec map[string]any, mainContainer, versionEnv string) (reviewedDigest string, hasExecStartup bool, err error) {
	if podSpec == nil || !Name(mainContainer) || (versionEnv != "" && !validEnvName(versionEnv)) {
		return "", false, Invalid("invalid Pod spec, container name, or version variable")
	}
	cp := deepCopyMap(podSpec)
	podReviewed, hasExec, err := splitPodSpec(cp, mainContainer, versionEnv)
	if err != nil {
		return "", false, err
	}
	return "sha256:" + v.Digest(podReviewed), hasExec, nil
}

// splitPodSpec mutates podSpec in place (stripping the bounded reviewed fields
// so podSpec becomes the core PodSpec) and returns the canonical podReviewed map.
func splitPodSpec(podSpec map[string]any, mainContainer, versionEnv string) (map[string]any, bool, error) {
	main, err := findUniqueMainContainer(podSpec, mainContainer)
	if err != nil {
		return nil, false, err
	}
	podReviewed := map[string]any{}

	// 1. Optional Pod terminationGracePeriodSeconds (1..3600, preserve omitted vs explicit).
	if rawGrace, exists := podSpec["terminationGracePeriodSeconds"]; exists && rawGrace != nil {
		n, ok := contract.ExactInt(rawGrace)
		if !ok || outRange(n, 1, maxPodGraceSeconds) {
			return nil, false, Invalid("terminationGracePeriodSeconds must be an integer between 1 and 3600")
		}
		podReviewed["terminationGracePeriodSeconds"] = n
	}
	delete(podSpec, "terminationGracePeriodSeconds")

	// 2. Main container resources (requests and limits only, valid non-negative quantities).
	resNorm, err := extractResources(main)
	if err != nil {
		return nil, false, err
	}
	if len(resNorm) > 0 {
		podReviewed["resources"] = resNorm
	}

	// 3. Main container startupProbe, readinessProbe, livenessProbe.
	hasExecStartup := false
	for _, probeKey := range [3]string{"startupProbe", "readinessProbe", "livenessProbe"} {
		rawProbe, exists := main[probeKey]
		delete(main, probeKey)
		if !exists || rawProbe == nil {
			continue
		}
		probeMap, ok := rawProbe.(map[string]any)
		if !ok {
			return nil, false, Invalid("invalid container probe definition")
		}
		normProbe, isExec, err := normalizeProbe(probeMap, probeKey == "startupProbe")
		if err != nil {
			return nil, false, err
		}
		if probeKey == "startupProbe" && isExec {
			hasExecStartup = true
		}
		podReviewed[probeKey] = normProbe
	}

	// 4. Main container non-sensitive literal env (leave valueFrom and versionEnv in core).
	envNorm, err := extractLiteralEnv(main, versionEnv)
	if err != nil {
		return nil, false, err
	}
	if len(envNorm) > 0 {
		podReviewed["env"] = envNorm
	}

	// 5. Bounded disk-backed emptyDir scratch volumes + main container mounts.
	scratchNorm, err := extractScratchVolumes(podSpec, main, mainContainer)
	if err != nil {
		return nil, false, err
	}
	if len(scratchNorm) > 0 {
		podReviewed["scratchVolumes"] = scratchNorm
	}

	return podReviewed, hasExecStartup, nil
}

func findUniqueMainContainer(podSpec map[string]any, mainContainer string) (map[string]any, error) {
	rawContainers, ok := podSpec["containers"].([]any)
	if !ok || len(rawContainers) == 0 {
		return nil, Invalid("pod spec must declare at least one container")
	}
	var main map[string]any
	for _, group := range [3]string{"containers", "initContainers", "ephemeralContainers"} {
		rawList, exists := podSpec[group]
		if !exists || rawList == nil {
			continue
		}
		list, ok := rawList.([]any)
		if !ok {
			return nil, Invalid("invalid container list in pod spec")
		}
		for _, item := range list {
			ct, ok := item.(map[string]any)
			if !ok || ct == nil {
				return nil, Invalid("invalid container entry in pod spec")
			}
			if name, _ := ct["name"].(string); name == mainContainer {
				if group != "containers" || main != nil {
					return nil, Invalid("main container name must be unique in pod spec")
				}
				main = ct
			}
		}
	}
	if main == nil {
		return nil, Invalid("declared main container was not found in pod spec")
	}
	return main, nil
}

func validResourceName(s string) bool {
	if outRange(len(s), 1, 253) || !utf8.ValidString(s) {
		return false
	}
	for i := 0; i < len(s); i++ {
		if ascii[s[i]]&(cAlnum|cDash|cDot|cUnd|cSlash) == 0 {
			return false
		}
	}
	return true
}

func extractResources(main map[string]any) (map[string]any, error) {
	raw, exists := main["resources"]
	delete(main, "resources")
	if !exists || raw == nil {
		return nil, nil
	}
	resMap, ok := raw.(map[string]any)
	if !ok {
		return nil, Invalid("invalid container resources object")
	}
	out := map[string]any{}
	for bucket, val := range resMap {
		if bucket != "requests" && bucket != "limits" {
			return nil, Invalid("unsupported container resources field")
		}
		if val == nil {
			continue
		}
		entries, ok := asStringAnyMap(val)
		if !ok {
			return nil, Invalid("invalid container resource map")
		}
		if len(entries) == 0 {
			continue
		}
		normBucket := make(map[string]string, len(entries))
		for resName, rawQty := range entries {
			qtyStr, ok := rawQty.(string)
			if !ok || qtyStr == "" || !validResourceName(resName) {
				return nil, Invalid("invalid container resource quantity")
			}
			q, err := resource.ParseQuantity(qtyStr)
			if err != nil || q.Sign() < 0 {
				return nil, Invalid("invalid container resource quantity")
			}
			normBucket[resName] = q.String()
		}
		out[bucket] = normBucket
	}
	return out, nil
}

func normalizeProbe(raw map[string]any, requireSuccessOne bool) (map[string]any, bool, error) {
	normalized := map[string]any{
		"initialDelaySeconds": 0,
		"timeoutSeconds":      1,
		"periodSeconds":       10,
		"successThreshold":    1,
		"failureThreshold":    3,
	}
	handlerCount := 0
	isExec := false
	for key, value := range raw {
		switch key {
		case "exec":
			handlerCount++
			isExec = true
			normExec, err := normalizeExecHandler(value)
			if err != nil {
				return nil, false, err
			}
			normalized["exec"] = normExec
		case "httpGet":
			handlerCount++
			normHTTP, err := normalizeHTTPGetHandler(value)
			if err != nil {
				return nil, false, err
			}
			normalized["httpGet"] = normHTTP
		case "tcpSocket":
			handlerCount++
			normTCP, err := normalizeTCPSocketHandler(value)
			if err != nil {
				return nil, false, err
			}
			normalized["tcpSocket"] = normTCP
		case "grpc":
			handlerCount++
			normGRPC, err := normalizeGRPCHandler(value)
			if err != nil {
				return nil, false, err
			}
			normalized["grpc"] = normGRPC
		case "terminationGracePeriodSeconds":
			if grace, ok := value.(int64); ok && grace > 0 {
				normalized[key] = grace
				continue
			}
			n, ok := contract.ExactInt(value)
			if !ok || n == 0 {
				return nil, false, Invalid("invalid probe setting")
			}
			normalized[key] = n
		case "initialDelaySeconds", "timeoutSeconds", "periodSeconds", "successThreshold", "failureThreshold":
			n, ok := contract.ExactInt(value)
			if !ok || key != "initialDelaySeconds" && n == 0 || key == "successThreshold" && requireSuccessOne && n != 1 {
				return nil, false, Invalid("invalid probe setting")
			}
			normalized[key] = n
		default:
			return nil, false, Invalid("unsupported probe field or handler")
		}
	}
	if handlerCount != 1 {
		return nil, false, Invalid("probe must declare exactly one supported handler")
	}
	return normalized, isExec, nil
}

func normalizeExecHandler(raw any) (map[string]any, error) {
	handler, ok := raw.(map[string]any)
	if !ok || len(handler) != 1 {
		return nil, Invalid("expected an exec probe with a nonempty command array")
	}
	argv, ok := handler["command"].([]any)
	if !ok || len(argv) == 0 {
		return nil, Invalid("expected an exec probe with a nonempty command array")
	}
	outArgv := make([]string, len(argv))
	for i, arg := range argv {
		s, ok := arg.(string)
		if !ok || !utf8.ValidString(s) || strings.ContainsRune(s, 0) || i == 0 && strings.TrimSpace(s) == "" {
			return nil, Invalid("invalid exec probe argument vector")
		}
		outArgv[i] = s
	}
	return map[string]any{"command": outArgv}, nil
}

func normalizeProbePort(raw any) (any, error) {
	if s, ok := raw.(string); ok {
		if !PortName(s) {
			return nil, Invalid("invalid probe port")
		}
		return s, nil
	}
	n, ok := contract.ExactInt(raw)
	if !ok || outRange(n, 1, 65535) {
		return nil, Invalid("invalid probe port")
	}
	return n, nil
}

func validProbeHost(s string) bool {
	return len(s) <= 253 && utf8.ValidString(s) && !strings.ContainsFunc(s, func(r rune) bool {
		return unicode.IsControl(r) || unicode.IsSpace(r)
	})
}

func normalizeHTTPGetHandler(raw any) (map[string]any, error) {
	m, ok := raw.(map[string]any)
	if !ok || m == nil {
		return nil, Invalid("invalid httpGet probe handler")
	}
	port, err := normalizeProbePort(m["port"])
	if err != nil {
		return nil, err
	}
	out := map[string]any{
		"port":   port,
		"path":   "",
		"scheme": "HTTP",
	}
	for key, val := range m {
		switch key {
		case "port":
		case "path":
			if val == nil {
				continue
			}
			s, ok := val.(string)
			if !ok || len(s) > 512 || !utf8.ValidString(s) || strings.ContainsFunc(s, func(r rune) bool {
				return unicode.IsControl(r) || unicode.IsSpace(r)
			}) || sensitiveEnvValueRe.MatchString(s) {
				return nil, Invalid("invalid httpGet probe path")
			}
			out["path"] = s
		case "scheme":
			if val == nil || val == "" {
				continue
			}
			s, ok := val.(string)
			if !ok || (s != "HTTP" && s != "HTTPS") {
				return nil, Invalid("invalid httpGet probe scheme")
			}
			out["scheme"] = s
		case "host":
			if val == nil || val == "" {
				continue
			}
			s, ok := val.(string)
			if !ok || !validProbeHost(s) {
				return nil, Invalid("invalid httpGet probe host")
			}
			out["host"] = s
		case "httpHeaders":
			if val == nil {
				continue
			}
			list, ok := val.([]any)
			if !ok {
				return nil, Invalid("invalid httpGet probe headers")
			}
			if len(list) == 0 {
				continue
			}
			headers := make([]map[string]string, 0, len(list))
			for _, item := range list {
				hm, ok := item.(map[string]any)
				if !ok || len(hm) != 2 {
					return nil, Invalid("invalid httpGet probe header")
				}
				hName, okN := hm["name"].(string)
				hVal, okV := hm["value"].(string)
				if !okN || !okV || !matchBytes(hName, 63, cAlpha, cAlnum|cDash) ||
					len(hVal) > 512 || !utf8.ValidString(hVal) || strings.ContainsFunc(hVal, unicode.IsControl) ||
					isSensitiveEnvName(hName) || sensitiveEnvValueRe.MatchString(hVal) {
					return nil, Invalid("invalid or sensitive httpGet probe header")
				}
				headers = append(headers, map[string]string{"name": hName, "value": hVal})
			}
			out["httpHeaders"] = headers
		default:
			return nil, Invalid("unsupported httpGet probe field")
		}
	}
	return out, nil
}

func normalizeTCPSocketHandler(raw any) (map[string]any, error) {
	m, ok := raw.(map[string]any)
	if !ok || m == nil {
		return nil, Invalid("invalid tcpSocket probe handler")
	}
	port, err := normalizeProbePort(m["port"])
	if err != nil {
		return nil, err
	}
	out := map[string]any{"port": port}
	for key, val := range m {
		switch key {
		case "port":
		case "host":
			if val == nil || val == "" {
				continue
			}
			s, ok := val.(string)
			if !ok || !validProbeHost(s) {
				return nil, Invalid("invalid tcpSocket probe host")
			}
			out["host"] = s
		default:
			return nil, Invalid("unsupported tcpSocket probe field")
		}
	}
	return out, nil
}

func normalizeGRPCHandler(raw any) (map[string]any, error) {
	m, ok := raw.(map[string]any)
	if !ok || m == nil {
		return nil, Invalid("invalid grpc probe handler")
	}
	port, ok := contract.ExactInt(m["port"])
	if !ok || outRange(port, 1, 65535) {
		return nil, Invalid("invalid grpc probe port")
	}
	out := map[string]any{"port": port, "service": ""}
	for key, val := range m {
		switch key {
		case "port":
		case "service":
			if val == nil || val == "" {
				continue
			}
			s, ok := val.(string)
			if !ok || !validProbeHost(s) {
				return nil, Invalid("invalid grpc probe service")
			}
			out["service"] = s
		default:
			return nil, Invalid("unsupported grpc probe field")
		}
	}
	return out, nil
}

func validTemplateEnvName(s string) bool {
	return matchBytes(s, 128, cAlpha|cUnd|cDash|cDot, cAlnum|cUnd|cDash|cDot)
}

func splitEnvTokens(name string) []string {
	var tokens []string
	var cur strings.Builder
	flush := func() {
		if cur.Len() > 0 {
			tokens = append(tokens, strings.ToUpper(cur.String()))
			cur.Reset()
		}
	}
	for i := 0; i < len(name); i++ {
		ch := name[i]
		if ch == '_' || ch == '-' || ch == '.' {
			flush()
			continue
		}
		if cur.Len() > 0 && ch >= 'A' && ch <= 'Z' {
			prev := name[i-1]
			nextLower := i+1 < len(name) && name[i+1] >= 'a' && name[i+1] <= 'z'
			if prev >= 'a' && prev <= 'z' || prev >= '0' && prev <= '9' || (prev >= 'A' && prev <= 'Z' && nextLower) {
				flush()
			}
		}
		cur.WriteByte(ch)
	}
	flush()
	return tokens
}

func isSensitiveEnvName(name string) bool {
	tokens := splitEnvTokens(name)
	for i, tok := range tokens {
		if sensitiveEnvTokens[tok] {
			return true
		}
		if i+1 < len(tokens) && sensitiveEnvPairs[[2]string{tok, tokens[i+1]}] {
			return true
		}
	}
	return false
}

func extractLiteralEnv(main map[string]any, versionEnv string) (map[string]string, error) {
	raw, exists := main["env"]
	if !exists || raw == nil {
		delete(main, "env")
		return nil, nil
	}
	list, ok := raw.([]any)
	if !ok {
		return nil, Invalid("invalid container env array")
	}
	seen := make(map[string]bool, len(list))
	coreEnv := make([]any, 0, len(list))
	reviewed := map[string]string{}
	for _, item := range list {
		entry, ok := item.(map[string]any)
		if !ok || entry == nil {
			return nil, Invalid("invalid container env entry")
		}
		name, ok := entry["name"].(string)
		if !ok || !validTemplateEnvName(name) || seen[name] {
			return nil, Invalid("invalid or duplicate container env name")
		}
		seen[name] = true
		if entry["valueFrom"] != nil || (versionEnv != "" && name == versionEnv) {
			coreEnv = append(coreEnv, entry)
			continue
		}
		for k := range entry {
			if k != "name" && k != "value" && k != "valueFrom" {
				return nil, Invalid("unsupported container env field")
			}
		}
		val := ""
		if rawVal, hasVal := entry["value"]; hasVal && rawVal != nil {
			s, ok := rawVal.(string)
			if !ok || len(s) > maxEnvValueBytes || !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
				return nil, Invalid("invalid literal container env value")
			}
			val = s
		}
		if name == "PATH" || strings.HasPrefix(name, "LD_") || strings.HasPrefix(name, "AGENTCD_") || strings.Contains(val, "$(") {
			coreEnv = append(coreEnv, entry)
			continue
		}
		if isSensitiveEnvName(name) || sensitiveEnvValueRe.MatchString(val) {
			return nil, Invalid("literal environment variables cannot contain credentials or secret patterns")
		}
		reviewed[name] = val
	}
	if len(coreEnv) == 0 {
		delete(main, "env")
	} else {
		main["env"] = coreEnv
	}
	return reviewed, nil
}

func extractScratchVolumes(podSpec, main map[string]any, mainContainer string) (map[string]any, error) {
	rawVols, hasVols := podSpec["volumes"]
	scratchSizes := map[string]int64{}
	if hasVols && rawVols != nil {
		vols, ok := rawVols.([]any)
		if !ok {
			return nil, Invalid("invalid pod volumes array")
		}
		seenNames := make(map[string]bool, len(vols))
		coreVols := make([]any, 0, len(vols))
		for _, item := range vols {
			vol, ok := item.(map[string]any)
			if !ok || vol == nil {
				return nil, Invalid("invalid pod volume entry")
			}
			vName, ok := vol["name"].(string)
			if !ok || !Name(vName) || seenNames[vName] {
				return nil, Invalid("invalid or duplicate pod volume name")
			}
			seenNames[vName] = true
			rawED, hasED := vol["emptyDir"]
			if !hasED {
				coreVols = append(coreVols, vol)
				continue
			}
			ed, ok := rawED.(map[string]any)
			if !ok || ed == nil || len(vol) != 2 {
				return nil, Invalid("emptyDir scratch volume must declare only name and bounded disk-backed emptyDir")
			}
			var sizeStr string
			for k, val := range ed {
				switch k {
				case "sizeLimit":
					s, ok := val.(string)
					if !ok || s == "" {
						return nil, Invalid("emptyDir scratch volume requires a positive sizeLimit up to 1Gi")
					}
					sizeStr = s
				case "medium":
					if val == nil || val == "" {
						continue
					}
					return nil, Invalid("emptyDir scratch volume must be disk-backed with empty medium")
				default:
					return nil, Invalid("unsupported emptyDir scratch volume field")
				}
			}
			if sizeStr == "" {
				return nil, Invalid("emptyDir scratch volume requires a positive sizeLimit up to 1Gi")
			}
			q, err := resource.ParseQuantity(sizeStr)
			if err != nil || q.Cmp(*minScratchQty) < 0 || q.Cmp(*maxScratchQty) > 0 || q.MilliValue()%1000 != 0 {
				return nil, Invalid("emptyDir scratch volume sizeLimit must be a whole byte quantity between 1 and 1Gi")
			}
			scratchSizes[vName] = q.Value()
		}
		if len(coreVols) == 0 {
			delete(podSpec, "volumes")
		} else {
			podSpec["volumes"] = coreVols
		}
	} else {
		delete(podSpec, "volumes")
	}

	if len(scratchSizes) == 0 {
		if rawM, ok := main["volumeMounts"]; ok {
			if rawM == nil {
				delete(main, "volumeMounts")
			} else if ml, ok := rawM.([]any); ok && len(ml) == 0 {
				delete(main, "volumeMounts")
			}
		}
		return nil, nil
	}

	// Forbid sidecars, initContainers, ephemeralContainers, and any volumeDevices
	// from referencing bounded scratch volumes.
	for _, group := range [3]string{"containers", "initContainers", "ephemeralContainers"} {
		list, _ := podSpec[group].([]any)
		for _, item := range list {
			ct, _ := item.(map[string]any)
			isMain := group == "containers" && ct["name"] == mainContainer
			if rawDevs, ok := ct["volumeDevices"]; ok && rawDevs != nil {
				devs, ok := rawDevs.([]any)
				if !ok {
					return nil, Invalid("invalid container volumeDevices array")
				}
				for _, d := range devs {
					dm, ok := d.(map[string]any)
					if !ok {
						return nil, Invalid("invalid container volumeDevice entry")
					}
					if name, _ := dm["name"].(string); scratchSizes[name] > 0 {
						return nil, Invalid("scratch emptyDir volumes cannot be used as volumeDevices")
					}
				}
			}
			if isMain {
				continue
			}
			if rawMounts, ok := ct["volumeMounts"]; ok && rawMounts != nil {
				mounts, ok := rawMounts.([]any)
				if !ok {
					return nil, Invalid("invalid container volumeMounts array")
				}
				for _, m := range mounts {
					mm, ok := m.(map[string]any)
					if !ok {
						return nil, Invalid("invalid container volumeMount entry")
					}
					if name, _ := mm["name"].(string); scratchSizes[name] > 0 {
						return nil, Invalid("scratch emptyDir volumes may only be mounted on the main container")
					}
				}
			}
		}
	}

	// Inspect main container mounts: separate scratch mounts, keep non-scratch
	// mounts in core, and reject overlaps with any mount on the main container.
	rawMounts, hasMounts := main["volumeMounts"]
	if !hasMounts || rawMounts == nil {
		return nil, Invalid("every bounded emptyDir scratch volume must be mounted on the main container")
	}
	mounts, ok := rawMounts.([]any)
	if !ok {
		return nil, Invalid("invalid main container volumeMounts array")
	}
	coreMounts := make([]any, 0, len(mounts))
	otherPaths := make([]string, 0, len(mounts))
	scratchReviewed := make(map[string]any, len(scratchSizes))
	scratchPaths := make([]string, 0, len(scratchSizes))

	for _, item := range mounts {
		mm, ok := item.(map[string]any)
		if !ok || mm == nil {
			return nil, Invalid("invalid main container volumeMount entry")
		}
		mName, _ := mm["name"].(string)
		sizeBytes, isScratch := scratchSizes[mName]
		if !isScratch {
			rawPath, ok := mm["mountPath"].(string)
			if !ok || rawPath == "" {
				return nil, Invalid("invalid mountPath on main container")
			}
			otherPaths = append(otherPaths, path.Clean(rawPath))
			coreMounts = append(coreMounts, mm)
			continue
		}
		if _, dup := scratchReviewed[mName]; dup {
			return nil, Invalid("duplicate mount for bounded emptyDir scratch volume")
		}
		readOnly := false
		var mountPath string
		for k, val := range mm {
			switch k {
			case "name":
			case "mountPath":
				s, ok := val.(string)
				if !ok || !templatePath(s) || s == "/" {
					return nil, Invalid("scratch emptyDir mountPath must be a canonical non-root path")
				}
				mountPath = s
			case "readOnly":
				if val == nil {
					continue
				}
				b, ok := val.(bool)
				if !ok {
					return nil, Invalid("invalid readOnly setting on scratch emptyDir mount")
				}
				readOnly = b
			default:
				return nil, Invalid("unsupported field on scratch emptyDir volumeMount")
			}
		}
		if mountPath == "" {
			return nil, Invalid("scratch emptyDir mountPath must be a canonical non-root path")
		}
		scratchPaths = append(scratchPaths, mountPath)
		scratchReviewed[mName] = map[string]any{
			"sizeLimitBytes": sizeBytes,
			"mountPath":      mountPath,
			"readOnly":       readOnly,
		}
	}

	if len(scratchReviewed) != len(scratchSizes) {
		return nil, Invalid("every bounded emptyDir scratch volume must be mounted on the main container")
	}

	// Reject overlapping paths among scratch mounts and between scratch and any
	// other mount (such as telemetry Secret or ConfigMap mounts) on main container.
	for i, sp := range scratchPaths {
		for j := i + 1; j < len(scratchPaths); j++ {
			if mountPathsOverlap(sp, scratchPaths[j]) {
				return nil, Invalid("overlapping scratch emptyDir mount paths")
			}
		}
		for _, op := range otherPaths {
			if mountPathsOverlap(sp, op) {
				return nil, Invalid("scratch emptyDir mount path overlaps an existing mount")
			}
		}
	}

	if len(coreMounts) == 0 {
		delete(main, "volumeMounts")
	} else {
		main["volumeMounts"] = coreMounts
	}
	return scratchReviewed, nil
}

func mountPathsOverlap(a, b string) bool {
	return a == "/" || b == "/" || a == b ||
		strings.HasPrefix(a+"/", b+"/") || strings.HasPrefix(b+"/", a+"/")
}

func asStringAnyMap(raw any) (map[string]any, bool) {
	switch m := raw.(type) {
	case map[string]any:
		return m, true
	case map[string]string:
		out := make(map[string]any, len(m))
		for k, val := range m {
			out[k] = val
		}
		return out, true
	default:
		return nil, false
	}
}

func deepCopyMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, val := range m {
		out[k] = deepCopyValue(val)
	}
	return out
}

func deepCopyValue(val any) any {
	switch x := val.(type) {
	case map[string]any:
		return deepCopyMap(x)
	case map[string]string:
		out := make(map[string]any, len(x))
		for k, s := range x {
			out[k] = s
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, elem := range x {
			out[i] = deepCopyValue(elem)
		}
		return out
	case []string:
		out := make([]any, len(x))
		for i, s := range x {
			out[i] = s
		}
		return out
	default:
		return x
	}
}
