package peers_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestT0B1OfflineStdlibModuleBuild(t *testing.T) {
	moduleRoot, err := os.Getwd()
	if err != nil {
		t.Fatalf("get module directory: %v", err)
	}
	modBytes, err := os.ReadFile(filepath.Join(moduleRoot, "go.mod"))
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}

	const wantModulePath = "leanin-grpc/tests/peers"
	modulePath := ""
	for _, raw := range strings.Split(string(modBytes), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "//") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		switch fields[0] {
		case "module":
			if len(fields) < 2 {
				t.Fatalf("malformed module directive in go.mod: %q", line)
			}
			modulePath = fields[1]
		case "require", "replace", "exclude":
			t.Fatalf("go.mod contains forbidden directive %q", line)
		}
	}
	if modulePath != wantModulePath {
		t.Fatalf("go.mod module path = %q, want %q", modulePath, wantModulePath)
	}
	if _, err := os.Stat(filepath.Join(moduleRoot, "go.sum")); !os.IsNotExist(err) {
		t.Fatalf("go.sum must not exist, stat err = %v", err)
	}

	baseEnv := append(os.Environ(),
		"GOPROXY=off",
		"GOSUMDB=off",
		"GOWORK=off",
		"GOTOOLCHAIN=local",
	)

	cmd := exec.Command("go", "list", "-m", "all")
	cmd.Dir = moduleRoot
	cmd.Env = baseEnv
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list -m all failed: %v\n%s", err, out)
	}
	if got := strings.TrimSpace(string(out)); got != modulePath {
		t.Fatalf("go list -m all = %q, want exactly %q", got, modulePath)
	}

	cmd = exec.Command("go", "list", "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "./...")
	cmd.Dir = moduleRoot
	cmd.Env = baseEnv
	out, err = cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list -deps failed: %v\n%s", err, out)
	}
	nonStandard := 0
	for _, raw := range strings.Split(string(out), "\n") {
		p := strings.TrimSpace(raw)
		if p == "" {
			continue
		}
		nonStandard++
		if p != modulePath && !strings.HasPrefix(p, modulePath+"/") {
			t.Errorf("non-standard dependency %q is not rooted at module %q", p, modulePath)
		}
	}
	if nonStandard == 0 {
		t.Errorf("go list -deps reported no non-standard packages; expected module packages under %q", modulePath)
	}

	emptyCache := t.TempDir()
	buildEnv := append(append([]string(nil), baseEnv...), "GOMODCACHE="+emptyCache)
	cmd = exec.Command("go", "build", "./...")
	cmd.Dir = moduleRoot
	cmd.Env = buildEnv
	out, err = cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("offline go build ./... failed: %v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(moduleRoot, "go.sum")); !os.IsNotExist(err) {
		t.Fatalf("go.sum exists after offline build, stat err = %v", err)
	}
}
