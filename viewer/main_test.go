package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// chartJobTemplate mirrors what the chart renders for the CronJob's
// jobTemplate.spec: DRY_RUN pinned to "false", surrounded by the other env the
// script reads. Trimmed to the fields withDryRun walks.
const chartJobTemplate = `{
  "backoffLimit": 1,
  "template": {
    "spec": {
      "restartPolicy": "Never",
      "containers": [{
        "name": "cleaner",
        "image": "alpine/k8s:1.31.1",
        "command": ["/bin/sh", "/scripts/clean.sh"],
        "env": [
          {"name": "REGISTRY_URL", "value": "http://registry:5000"},
          {"name": "DRY_RUN", "value": "false"},
          {"name": "GC_ENABLED", "value": "true"}
        ]
      }]
    }
  }
}`

// envOf returns the env vars of the container'th container in a jobTemplate spec.
func envOf(t *testing.T, specJSON json.RawMessage, container int) map[string]any {
	t.Helper()
	var spec struct {
		Template struct {
			Spec struct {
				Containers []struct {
					Env []struct {
						Name      string          `json:"name"`
						Value     string          `json:"value"`
						ValueFrom json.RawMessage `json:"valueFrom"`
					} `json:"env"`
				} `json:"containers"`
			} `json:"spec"`
		} `json:"template"`
	}
	if err := json.Unmarshal(specJSON, &spec); err != nil {
		t.Fatalf("result is not valid JSON: %v", err)
	}
	if len(spec.Template.Spec.Containers) <= container {
		t.Fatalf("want at least %d container(s), got %d", container+1, len(spec.Template.Spec.Containers))
	}
	out := map[string]any{}
	for _, e := range spec.Template.Spec.Containers[container].Env {
		if _, dup := out[e.Name]; dup {
			// A duplicate would make the override ambiguous: the last entry
			// wins in Kubernetes, so a stale first copy must not survive.
			t.Fatalf("env %q appears more than once", e.Name)
		}
		if e.ValueFrom != nil {
			out[e.Name] = "valueFrom:" + string(e.ValueFrom)
			continue
		}
		out[e.Name] = e.Value
	}
	return out
}

func TestWithDryRunOverridesChartValue(t *testing.T) {
	for _, tc := range []struct {
		name   string
		dryRun bool
		want   string
	}{
		{"preview", true, "true"},
		{"live", false, "false"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := withDryRun(json.RawMessage(chartJobTemplate), tc.dryRun)
			if err != nil {
				t.Fatalf("withDryRun: %v", err)
			}
			env := envOf(t, got, 0)
			if env["DRY_RUN"] != tc.want {
				t.Errorf("DRY_RUN = %v, want %q", env["DRY_RUN"], tc.want)
			}
			// The rest of the template has to survive intact — the Job is
			// useless if the override drops the registry URL or the GC flag.
			if env["REGISTRY_URL"] != "http://registry:5000" {
				t.Errorf("REGISTRY_URL = %v, want it preserved", env["REGISTRY_URL"])
			}
			if env["GC_ENABLED"] != "true" {
				t.Errorf("GC_ENABLED = %v, want it preserved", env["GC_ENABLED"])
			}
			if !strings.Contains(string(got), `"/scripts/clean.sh"`) {
				t.Error("command was lost from the pod template")
			}
		})
	}
}

func TestWithDryRunAddsMissingEnv(t *testing.T) {
	// A template with no DRY_RUN at all: the script defaults to dry-run, so the
	// live path in particular must not rely on the var already being there.
	const noEnv = `{"template":{"spec":{"containers":[{"name":"cleaner"}]}}}`
	got, err := withDryRun(json.RawMessage(noEnv), false)
	if err != nil {
		t.Fatalf("withDryRun: %v", err)
	}
	if env := envOf(t, got, 0); env["DRY_RUN"] != "false" {
		t.Errorf("DRY_RUN = %v, want %q", env["DRY_RUN"], "false")
	}
}

func TestWithDryRunDropsValueFrom(t *testing.T) {
	// A valueFrom alongside value is rejected by the API, and on its own it
	// would override whatever we set — so it must be removed, not left behind.
	const fromSecret = `{"template":{"spec":{"containers":[{"name":"cleaner","env":[
		{"name":"DRY_RUN","valueFrom":{"configMapKeyRef":{"name":"cfg","key":"dry"}}}]}]}}}`
	got, err := withDryRun(json.RawMessage(fromSecret), true)
	if err != nil {
		t.Fatalf("withDryRun: %v", err)
	}
	if env := envOf(t, got, 0); env["DRY_RUN"] != "true" {
		t.Errorf("DRY_RUN = %v, want a plain %q with no valueFrom", env["DRY_RUN"], "true")
	}
}

func TestWithDryRunCoversEverySidecar(t *testing.T) {
	const twoContainers = `{"template":{"spec":{"containers":[
		{"name":"cleaner","env":[{"name":"DRY_RUN","value":"false"}]},
		{"name":"sidecar","env":[{"name":"DRY_RUN","value":"false"}]}]}}}`
	got, err := withDryRun(json.RawMessage(twoContainers), true)
	if err != nil {
		t.Fatalf("withDryRun: %v", err)
	}
	for i := range 2 {
		if env := envOf(t, got, i); env["DRY_RUN"] != "true" {
			t.Errorf("container %d: DRY_RUN = %v, want %q", i, env["DRY_RUN"], "true")
		}
	}
}

func TestTagIsNamed(t *testing.T) {
	for _, tc := range []struct {
		name     string
		patterns string
		tag      string
		want     bool
	}{
		{"empty patterns match nothing", "", "latest", false},
		{"exact match", "latest, stable", "latest", true},
		{"exact non-match", "latest, stable", "v1.2.3", false},
		{"glob star", "v*", "v1.2.3", true},
		{"glob star no match", "v*", "1.2.3", false},
		{"prefix glob", "release-*", "release-2024", true},
		{"whitespace around patterns is trimmed", "  latest ,  v* ", "v9", true},
		{"single char glob", "build-?", "build-7", true},
		{"single char glob too long", "build-?", "build-77", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tagIsNamed(tc.tag, tc.patterns); got != tc.want {
				t.Errorf("tagIsNamed(%q, %q) = %v, want %v", tc.tag, tc.patterns, got, tc.want)
			}
		})
	}
}

func TestManifestIsNamedAnyTag(t *testing.T) {
	// A manifest is named if ANY of its tags matches — one release tag protects
	// the manifest even when it also carries ephemeral tags.
	if !manifestIsNamed([]string{"abc123", "latest"}, "latest") {
		t.Error("manifest with a matching tag should be named")
	}
	if manifestIsNamed([]string{"abc123", "def456"}, "latest, v*") {
		t.Error("manifest with only ephemeral tags should be unnamed")
	}
	if manifestIsNamed(nil, "latest") {
		t.Error("untagged manifest should be unnamed")
	}
}

func mkMf(digest string, ageDays int, has bool) mf {
	// Older manifests get an earlier time; base is fixed so tests are stable.
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	m := mf{digest: digest, has: has}
	if has {
		m.created = base.Add(-time.Duration(ageDays) * 24 * time.Hour)
	}
	return m
}

func keptDigests(kept map[string]bool) []string {
	var out []string
	for d := range kept {
		out = append(out, d)
	}
	return out
}

func TestSelectKeep(t *testing.T) {
	// newest→oldest: a(0d) b(1d) c(2d)
	a, b, c := mkMf("a", 0, true), mkMf("b", 1, true), mkMf("c", 2, true)

	t.Run("legacy keep-one keeps newest", func(t *testing.T) {
		kept, skipped := selectKeep([]mf{c, a, b}, 1)
		if skipped || len(kept) != 1 || !kept["a"] {
			t.Fatalf("kept=%v skipped=%v, want only a", keptDigests(kept), skipped)
		}
	})

	t.Run("keep N keeps the N newest", func(t *testing.T) {
		kept, _ := selectKeep([]mf{c, a, b}, 2)
		if len(kept) != 2 || !kept["a"] || !kept["b"] {
			t.Fatalf("kept=%v, want a and b", keptDigests(kept))
		}
	})

	t.Run("keep >= count keeps all", func(t *testing.T) {
		kept, skipped := selectKeep([]mf{a, b}, 5)
		if skipped || len(kept) != 2 {
			t.Fatalf("kept=%v skipped=%v, want all kept", keptDigests(kept), skipped)
		}
	})

	t.Run("keep zero prunes everything", func(t *testing.T) {
		kept, skipped := selectKeep([]mf{a, b}, 0)
		if skipped || len(kept) != 0 {
			t.Fatalf("kept=%v skipped=%v, want none kept", keptDigests(kept), skipped)
		}
	})

	t.Run("no timestamps and keep>0 keeps all and flags skipped", func(t *testing.T) {
		x, y := mkMf("x", 0, false), mkMf("y", 0, false)
		kept, skipped := selectKeep([]mf{x, y}, 1)
		if !skipped || len(kept) != 2 {
			t.Fatalf("kept=%v skipped=%v, want all kept and skipped=true", keptDigests(kept), skipped)
		}
	})

	t.Run("no timestamps but keep zero still prunes all", func(t *testing.T) {
		x, y := mkMf("x", 0, false), mkMf("y", 0, false)
		kept, skipped := selectKeep([]mf{x, y}, 0)
		if skipped || len(kept) != 0 {
			t.Fatalf("kept=%v skipped=%v, want none kept", keptDigests(kept), skipped)
		}
	})

	t.Run("timestamped manifests are preferred over untimestamped", func(t *testing.T) {
		// Two have times, one does not; keeping 2 should keep the timestamped ones.
		none := mkMf("none", 0, false)
		kept, skipped := selectKeep([]mf{none, a, b}, 2)
		if skipped || !kept["a"] || !kept["b"] || kept["none"] {
			t.Fatalf("kept=%v skipped=%v, want a and b (timestamped)", keptDigests(kept), skipped)
		}
	})
}

func TestParseKeep(t *testing.T) {
	for _, tc := range []struct {
		in   string
		def  int
		want int
	}{
		{"0", 5, 0},   // zero is valid (prune the whole class)
		{"3", 5, 3},   //
		{" 7 ", 5, 7}, // trimmed
		{"-1", 5, 5},  // negative falls back
		{"", 5, 5},    // empty falls back
		{"abc", 5, 5}, // non-numeric falls back
		{"1.5", 5, 5}, // non-integer falls back
	} {
		if got := parseKeep(tc.in, tc.def); got != tc.want {
			t.Errorf("parseKeep(%q, %d) = %d, want %d", tc.in, tc.def, got, tc.want)
		}
	}
}

func TestWithDryRunRejectsMalformedTemplate(t *testing.T) {
	// Better to fail the button than to create a Job whose mode we could not
	// set — an unset DRY_RUN on a "Dry run" click would delete for real.
	for name, spec := range map[string]string{
		"not JSON":      `{`,
		"no template":   `{"backoffLimit":1}`,
		"no pod spec":   `{"template":{}}`,
		"no containers": `{"template":{"spec":{"containers":[]}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := withDryRun(json.RawMessage(spec), true); err == nil {
				t.Error("want an error, got nil")
			}
		})
	}
}
