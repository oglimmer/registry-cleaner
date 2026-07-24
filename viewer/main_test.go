package main

import (
	"encoding/json"
	"strings"
	"testing"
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
